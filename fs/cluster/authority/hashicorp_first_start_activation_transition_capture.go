package authority

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"time"

	"github.com/lfhy/compactfs/utils/raftstore"
)

func ownFirstStartActivationTransitionSpec(ctx context.Context, path string, spec HashiCorpFirstStartActivationTransitionSpec) (HashiCorpFirstStartActivationTransitionSpec, string, error) {
	var zero HashiCorpFirstStartActivationTransitionSpec
	if !validFirstStartAuthorityService(spec.AuthorityService) || spec.RolloutMigrationID == "" || spec.ReleaseAt.IsZero() {
		return zero, "", ErrMigrationMismatch
	}
	if err := ValidateHashiCorpTargetManifestForAuthority(spec.Target, spec.Authority); err != nil {
		return zero, "", err
	}
	roots, err := ownFirstStartServingReleaseDirectories(ctx, spec.AuthorityDirectories)
	if err != nil {
		return zero, "", err
	}
	states, err := ownFirstStartServingReleaseDirectories(ctx, spec.StateDirectories)
	if err != nil {
		return zero, "", err
	}
	spec.AuthorityDirectories, spec.StateDirectories = roots, states
	for _, field := range []*string{&spec.ReceiptPath, &spec.SeedInventoryPath, &spec.RestoreBundlePath, &spec.InventoryPath} {
		*field, err = normalizeHashiCorpInventoryPath(*field)
		if err != nil {
			return zero, "", err
		}
	}
	spec.SourceImageDirectory, err = normalizeHashiCorpEvidenceDirectory(spec.SourceImageDirectory)
	if err != nil {
		return zero, "", err
	}
	path, err = firstStartServingReleasePlanPath(path, roots)
	if err != nil {
		return zero, "", err
	}
	shape := HashiCorpFirstStartActivationTransitionIntent{ReceiptPath: spec.ReceiptPath, SeedInventoryPath: spec.SeedInventoryPath, RestoreBundlePath: spec.RestoreBundlePath, SourceImageDirectory: spec.SourceImageDirectory, InventoryPath: spec.InventoryPath, AuthorityDirectories: roots, StateDirectories: states}
	if err := validateFirstStartActivationTransitionPaths(shape, path); err != nil {
		return zero, "", err
	}
	info, err := os.Stat(filepath.Dir(spec.InventoryPath))
	if err != nil {
		return zero, "", err
	}
	if !info.IsDir() {
		return zero, "", ErrMigrationMismatch
	}
	if err := ValidateHashiCorpAuthorityRuntimeRootSet(spec.Target, spec.Authority, roots, states); err != nil {
		return zero, "", err
	}
	// Own the typed manifests as well as the directory maps.
	a, err := json.Marshal(spec.Authority)
	if err != nil {
		return zero, "", err
	}
	spec.Authority = AuthorityMigrationManifest{}
	if err := decodeWholeCanonical(a, &spec.Authority); err != nil {
		return zero, "", err
	}
	t, err := json.Marshal(spec.Target)
	if err != nil {
		return zero, "", err
	}
	spec.Target = HashiCorpTargetManifest{}
	if err := decodeWholeCanonical(t, &spec.Target); err != nil {
		return zero, "", err
	}
	return spec, path, nil
}

func firstStartActivationTransitionRead(ctx context.Context, path string, limit int64, b *wholeTransitionBudget) ([]byte, error) {
	if err := servingReleaseContext(ctx); err != nil {
		return nil, err
	}
	if err := rejectHashiCorpStatePathSymlinks(path); err != nil {
		return nil, err
	}
	if b.used >= b.limit {
		return nil, raftstore.ErrObservationLimit
	}
	remaining := int64(b.limit - b.used)
	if limit > remaining {
		limit = remaining
	}
	raw, err := readHashiCorpRegularFile(path, limit)
	if err != nil {
		return nil, err
	}
	if err := b.charge(raw); err != nil {
		return nil, err
	}
	if err := servingReleaseContext(ctx); err != nil {
		return nil, err
	}
	return raw, nil
}

func firstStartActivationTransitionSource(ctx context.Context, directory string, authority AuthorityMigrationManifest, expectedArtifact []byte, expectedSHA string, b *wholeTransitionBudget) ([]byte, AuthoritySnapshotImage, error) {
	var zero AuthoritySnapshotImage
	raw, err := firstStartActivationTransitionRead(ctx, AuthoritySnapshotImageArtifactPath(directory), maxAuthoritySnapshotImageArtifactBytes, b)
	if err != nil {
		return nil, zero, err
	}
	if expectedArtifact != nil && !bytes.Equal(expectedArtifact, raw) {
		return nil, zero, ErrMigrationFork
	}
	var artifact AuthoritySnapshotImageArtifact
	if err := decodeWholeCanonical(raw, &artifact); err != nil {
		return nil, zero, err
	}
	if artifact.ImageBytes <= 0 || uint64(artifact.ImageBytes) > b.limit-b.used {
		return nil, zero, raftstore.ErrObservationLimit
	}
	if expectedSHA != "" && artifact.ImageSHA256 != expectedSHA {
		return nil, zero, ErrMigrationMismatch
	}
	payload, err := firstStartActivationTransitionRead(ctx, AuthoritySnapshotImagePayloadPath(directory), artifact.ImageBytes, b)
	if err != nil {
		return nil, zero, err
	}
	if err := validateAuthoritySnapshotImageArtifact(artifact, authority, payload); err != nil {
		return nil, zero, err
	}
	image, err := DecodeAuthoritySnapshotImage(payload)
	if err != nil {
		return nil, zero, err
	}
	if err := servingReleaseContext(ctx); err != nil {
		return nil, zero, err
	}
	return raw, image, nil
}

func collectFirstStartActivationTransitionIntent(ctx context.Context, spec HashiCorpFirstStartActivationTransitionSpec) (HashiCorpFirstStartActivationTransitionIntent, error) {
	var zero HashiCorpFirstStartActivationTransitionIntent
	intent := HashiCorpFirstStartActivationTransitionIntent{Format: hashicorpActivationTransitionIntentFormat, FormatVersion: 1, AuthorityService: spec.AuthorityService, RolloutMigrationID: spec.RolloutMigrationID, ReceiptPath: spec.ReceiptPath, SeedInventoryPath: spec.SeedInventoryPath, RestoreBundlePath: spec.RestoreBundlePath, SourceImageDirectory: spec.SourceImageDirectory, InventoryPath: spec.InventoryPath, AuthorityDirectories: cloneWholeStringMap(spec.AuthorityDirectories), StateDirectories: cloneWholeStringMap(spec.StateDirectories), ReleasedAt: spec.ReleaseAt.UTC().Format(time.RFC3339)}
	var err error
	intent.Artifacts.AuthorityMigration, err = json.Marshal(spec.Authority)
	if err != nil {
		return zero, err
	}
	intent.Artifacts.TargetManifest, err = json.Marshal(spec.Target)
	if err != nil {
		return zero, err
	}
	b := wholeTransitionBudget{limit: MaxHashiCorpFirstStartActivationTransitionBytes}
	if err := b.charge(intent.Artifacts.AuthorityMigration); err != nil {
		return zero, err
	}
	if err := b.charge(intent.Artifacts.TargetManifest); err != nil {
		return zero, err
	}
	intent.Artifacts.Receipt, err = firstStartActivationTransitionRead(ctx, spec.ReceiptPath, maxAuthorityConversionReceiptBytes, &b)
	if err != nil {
		return zero, err
	}
	var receipt AuthorityConversionReceipt
	if err := decodeWholeCanonical(intent.Artifacts.Receipt, &receipt); err != nil {
		return zero, err
	}
	if err := ValidateAuthorityConversionReceiptForTarget(receipt, spec.Authority, spec.Target); err != nil {
		return zero, err
	}
	artifactRaw, image, err := firstStartActivationTransitionSource(ctx, spec.SourceImageDirectory, spec.Authority, nil, receipt.ImageSHA256, &b)
	if err != nil {
		return zero, err
	}
	if image.Last != receipt.JournalEntries || image.HeadHash != receipt.JournalHeadHash {
		return zero, ErrMigrationMismatch
	}
	intent.SourceImageArtifactBytes = artifactRaw
	intent.SourceImageSHA256 = receipt.ImageSHA256
	intent.Artifacts.SeedInventory, err = firstStartActivationTransitionRead(ctx, spec.SeedInventoryPath, maxStateInventoryDocumentBytes, &b)
	if err != nil {
		return zero, err
	}
	intent.Artifacts.RestoreBundle, err = firstStartActivationTransitionRead(ctx, spec.RestoreBundlePath, maxHashicorpFirstStartRestoreBundleBytes, &b)
	if err != nil {
		return zero, err
	}
	intent.Artifacts.Members = make(map[string]HashiCorpInitializationTransitionMemberArtifacts, len(spec.Target.Members))
	for _, id := range firstStartServingReleaseIDs(spec.AuthorityDirectories) {
		root, state := spec.AuthorityDirectories[id], spec.StateDirectories[id]
		if err := firstStartActivationTransitionInitialAbsence(root); err != nil {
			return zero, err
		}
		if len(intent.Artifacts.ActivationHold) == 0 {
			intent.Artifacts.ActivationHold, err = firstStartActivationTransitionRead(ctx, HashiCorpFirstStartActivationHoldPath(root), maxHashicorpFirstStartActivationBytes, &b)
			if err != nil {
				return zero, err
			}
		}
		ma := HashiCorpInitializationTransitionMemberArtifacts{}
		for _, item := range []struct {
			path   string
			output *[]byte
		}{
			{HashiCorpFirstStartRestorePath(root), &ma.Sidecar},
			{HashiCorpFirstStartServingHoldPath(root), &ma.ServingHold},
			{HashiCorpFirstStartServingHistoryOriginPath(root), &ma.ServingHistoryOrigin},
			{filepath.Join(state, "engine-identity.json"), &ma.EngineIdentity},
			{filepath.Join(state, "bootstrap-state.json"), &ma.BootstrapState},
		} {
			*item.output, err = firstStartActivationTransitionRead(ctx, item.path, maxHashicorpFirstStartActivationBytes, &b)
			if err != nil {
				return zero, err
			}
		}
		intent.Artifacts.Members[id] = ma
		history, err := ReadHashiCorpFirstStartServingHistory(ctx, root, id, spec.AuthorityService)
		if err != nil {
			return zero, err
		}
		if history.AuthorizationAttempted || history.Granted {
			return zero, ErrMigrationMismatch
		}
	}
	if err := servingReleaseContext(ctx); err != nil {
		return zero, err
	}
	// The only observation of mutable store/snapshot hashes in this feature.
	inventory, err := InspectHashiCorpTargetState(spec.Target, spec.StateDirectories, spec.ReleaseAt)
	if err != nil {
		return zero, err
	}
	intent.Artifacts.CompletedInventory, err = json.Marshal(inventory)
	if err != nil {
		return zero, err
	}
	intent.CompletedInventorySHA256, err = HashiCorpTargetStateInventorySHA256(spec.Target, inventory)
	if err != nil {
		return zero, err
	}
	intent.CompletedInventoryRawSHA256 = nativeVerificationSHA(intent.Artifacts.CompletedInventory)
	var hold HashiCorpFirstStartActivationHold
	if err := decodeWholeCanonical(intent.Artifacts.ActivationHold, &hold); err != nil {
		return zero, err
	}
	release := HashiCorpFirstStartActivationRelease{Format: hashicorpFirstStartActivationReleaseFormat, FormatVersion: hashicorpFirstStartActivationVersion, RolloutMigrationID: spec.RolloutMigrationID, HoldSHA256: nativeVerificationSHA(intent.Artifacts.ActivationHold), CompletedInventorySHA256: intent.CompletedInventorySHA256, ReleasedAt: intent.ReleasedAt}
	intent.Artifacts.ActivationRelease, err = MarshalHashiCorpFirstStartActivationRelease(release)
	if err != nil {
		return zero, err
	}
	return sealFirstStartActivationTransitionIntent(intent)
}

func firstStartActivationTransitionInitialAbsence(root string) error {
	for _, path := range []string{HashiCorpFirstStartActivationReleasePath(root), HashiCorpFirstStartActivationAttemptPath(root), HashiCorpFirstStartActivationCompletePath(root), HashiCorpFirstStartServingHistoryIntentPath(root), HashiCorpFirstStartServingAuthorizationPath(root)} {
		if _, err := os.Lstat(path); !errors.Is(err, os.ErrNotExist) {
			if err != nil {
				return err
			}
			return ErrMigrationFork
		}
	}
	return nil
}

func validateFirstStartActivationTransitionCurrent(ctx context.Context, path string, intent HashiCorpFirstStartActivationTransitionIntent, initial bool) error {
	if err := servingReleaseContext(ctx); err != nil {
		return err
	}
	if err := validateFirstStartActivationTransitionIntent(intent, true); err != nil {
		return err
	}
	if err := validateFirstStartActivationTransitionPaths(intent, path); err != nil {
		return err
	}
	var authority AuthorityMigrationManifest
	if err := decodeWholeCanonical(intent.Artifacts.AuthorityMigration, &authority); err != nil {
		return err
	}
	var target HashiCorpTargetManifest
	if err := decodeWholeCanonical(intent.Artifacts.TargetManifest, &target); err != nil {
		return err
	}
	if err := ValidateHashiCorpAuthorityRuntimeRootSet(target, authority, intent.AuthorityDirectories, intent.StateDirectories); err != nil {
		return err
	}
	expect := func(path string, raw []byte) error {
		if err := servingReleaseContext(ctx); err != nil {
			return err
		}
		if err := rejectHashiCorpStatePathSymlinks(path); err != nil {
			return err
		}
		got, err := readHashiCorpRegularFile(path, int64(len(raw))+1)
		if err != nil {
			return err
		}
		if !bytes.Equal(got, raw) {
			return ErrMigrationFork
		}
		return nil
	}
	for _, item := range []firstStartActivationTransitionFile{
		{intent.ReceiptPath, intent.Artifacts.Receipt}, {intent.SeedInventoryPath, intent.Artifacts.SeedInventory}, {intent.RestoreBundlePath, intent.Artifacts.RestoreBundle},
	} {
		if err := expect(item.path, item.raw); err != nil {
			return err
		}
	}
	b := wholeTransitionBudget{limit: MaxHashiCorpFirstStartActivationTransitionBytes}
	if err := chargeWholeArtifacts(&b, intent.Artifacts); err != nil {
		return err
	}
	_, image, err := firstStartActivationTransitionSource(ctx, intent.SourceImageDirectory, authority, intent.SourceImageArtifactBytes, intent.SourceImageSHA256, &b)
	if err != nil {
		return err
	}
	var receipt AuthorityConversionReceipt
	if err := decodeWholeCanonical(intent.Artifacts.Receipt, &receipt); err != nil {
		return err
	}
	if image.Last != receipt.JournalEntries || image.HeadHash != receipt.JournalHeadHash {
		return ErrMigrationMismatch
	}
	if err := firstStartServingReleaseExisting(intent.InventoryPath, intent.Artifacts.CompletedInventory, maxStateInventoryDocumentBytes); err != nil {
		return err
	}
	for _, id := range firstStartServingReleaseIDs(intent.AuthorityDirectories) {
		root, state := intent.AuthorityDirectories[id], intent.StateDirectories[id]
		ma := intent.Artifacts.Members[id]
		for _, item := range []firstStartActivationTransitionFile{
			{filepath.Join(root, authorityMigrationFile), intent.Artifacts.AuthorityMigration},
			{HashiCorpTargetManifestPath(root), intent.Artifacts.TargetManifest},
			{HashiCorpFirstStartRestorePath(root), ma.Sidecar},
			{HashiCorpFirstStartActivationHoldPath(root), intent.Artifacts.ActivationHold},
			{HashiCorpFirstStartServingHoldPath(root), ma.ServingHold},
			{HashiCorpFirstStartServingHistoryOriginPath(root), ma.ServingHistoryOrigin},
			{filepath.Join(state, "engine-identity.json"), ma.EngineIdentity},
			{filepath.Join(state, "bootstrap-state.json"), ma.BootstrapState},
		} {
			if err := expect(item.path, item.raw); err != nil {
				return err
			}
		}
		for _, item := range firstStartActivationTransitionEvidence(intent, root) {
			if err := firstStartServingReleaseExisting(item.path, item.raw, MaxHashiCorpFirstStartActivationTransitionBytes); err != nil {
				return err
			}
		}
		if initial {
			if err := firstStartActivationTransitionInitialAbsence(root); err != nil {
				return err
			}
		} else {
			if err := firstStartServingReleaseExisting(HashiCorpFirstStartActivationReleasePath(root), intent.Artifacts.ActivationRelease, maxHashicorpFirstStartActivationBytes); err != nil {
				return err
			}
			if _, err := hashicorpFirstStartActivationAttempted(root); err != nil {
				return err
			}
			if _, err := HashiCorpFirstStartActivationCompleted(root); err != nil {
				return err
			}
		}
		history, err := ReadHashiCorpFirstStartServingHistory(ctx, root, id, intent.AuthorityService)
		if err != nil {
			return err
		}
		if initial && (history.AuthorizationAttempted || history.Granted) {
			return ErrMigrationMismatch
		}
	}
	return servingReleaseContext(ctx)
}
