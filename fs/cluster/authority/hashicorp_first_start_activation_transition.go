package authority

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"reflect"
	"time"
)

const (
	hashicorpActivationTransitionIntentFormat = "compactfs-hashicorp-first-start-activation-transition-intent"
	// This aggregate includes the retained source image, all original raw
	// records and the final intent JSON, rather than a separate per-file cap.
	MaxHashiCorpFirstStartActivationTransitionBytes = 64 << 20
)

// HashiCorpFirstStartActivationTransitionSpec fixes the historical completed
// inventory before activation is released. ReleaseAt must be the original
// hold's CreatedAt; retries cannot choose a new cut or timestamp.
type HashiCorpFirstStartActivationTransitionSpec struct {
	Authority            AuthorityMigrationManifest
	Target               HashiCorpTargetManifest
	ReceiptPath          string
	SeedInventoryPath    string
	RestoreBundlePath    string
	SourceImageDirectory string
	InventoryPath        string
	AuthorityDirectories map[string]string
	StateDirectories     map[string]string
	AuthorityService     string
	RolloutMigrationID   string
	ReleaseAt            time.Time
}

// HashiCorpFirstStartActivationTransitionIntent contains no source payload,
// credentials, serving grant or product completion. Its original bytes are
// an offline replay plan, never authenticated whole-target transition proof.
type HashiCorpFirstStartActivationTransitionIntent struct {
	Format                      string                                     `json:"format"`
	FormatVersion               uint32                                     `json:"format_version"`
	AuthorityService            string                                     `json:"authority_service"`
	RolloutMigrationID          string                                     `json:"rollout_migration_id"`
	ReceiptPath                 string                                     `json:"receipt_path"`
	SeedInventoryPath           string                                     `json:"seed_inventory_path"`
	RestoreBundlePath           string                                     `json:"restore_bundle_path"`
	SourceImageDirectory        string                                     `json:"source_image_directory"`
	InventoryPath               string                                     `json:"inventory_path"`
	AuthorityDirectories        map[string]string                          `json:"authority_directories"`
	StateDirectories            map[string]string                          `json:"state_directories"`
	ReleasedAt                  string                                     `json:"released_at"`
	SourceImageArtifactBytes    []byte                                     `json:"source_image_artifact_bytes"`
	SourceImageSHA256           string                                     `json:"source_image_sha256"`
	Artifacts                   HashiCorpInitializationTransitionArtifacts `json:"artifacts"`
	CompletedInventorySHA256    string                                     `json:"completed_inventory_sha256"`
	CompletedInventoryRawSHA256 string                                     `json:"completed_inventory_raw_sha256"`
	SHA256                      string                                     `json:"sha256,omitempty"`
}

type HashiCorpFirstStartActivationTransitionResult struct {
	Version            uint32 `json:"version"`
	IntentSHA256       string `json:"intent_sha256"`
	Members            int    `json:"members"`
	ActivationReleased bool   `json:"activation_released"`
}

// The dependencies are call-owned. Failure after publication may leave a
// durable subset; callers resume this exact intent and never assume no writes.
type firstStartActivationTransitionIO struct {
	Durability     firstStartServingReleaseIO
	PublishRelease func(string, []byte) error
}

func defaultFirstStartActivationTransitionIO() firstStartActivationTransitionIO {
	return firstStartActivationTransitionIO{Durability: defaultFirstStartServingReleaseIO(), PublishRelease: publishHashicorpFirstStartActivationFile}
}

// PrepareHashiCorpFirstStartActivationTransition publishes only an immutable
// intent. Existing intents are validated and re-synchronized without inspecting
// the mutable Raft store or snapshot bytes, even after legitimate business use.
func PrepareHashiCorpFirstStartActivationTransition(ctx context.Context, path string, spec HashiCorpFirstStartActivationTransitionSpec) (HashiCorpFirstStartActivationTransitionIntent, error) {
	return prepareHashiCorpFirstStartActivationTransition(ctx, path, spec, defaultFirstStartActivationTransitionIO())
}

func prepareHashiCorpFirstStartActivationTransition(ctx context.Context, path string, spec HashiCorpFirstStartActivationTransitionSpec, ops firstStartActivationTransitionIO) (HashiCorpFirstStartActivationTransitionIntent, error) {
	var zero HashiCorpFirstStartActivationTransitionIntent
	if err := servingReleaseContext(ctx); err != nil {
		return zero, err
	}
	spec, path, err := ownFirstStartActivationTransitionSpec(ctx, path, spec)
	if err != nil {
		return zero, err
	}
	if _, err := os.Lstat(path); err == nil {
		intent, err := LoadHashiCorpFirstStartActivationTransitionIntent(path)
		if err != nil {
			return zero, err
		}
		authorityRaw, err := json.Marshal(spec.Authority)
		if err != nil {
			return zero, err
		}
		targetRaw, err := json.Marshal(spec.Target)
		if err != nil {
			return zero, err
		}
		if intent.AuthorityService != spec.AuthorityService || intent.RolloutMigrationID != spec.RolloutMigrationID || intent.ReceiptPath != spec.ReceiptPath || intent.SeedInventoryPath != spec.SeedInventoryPath || intent.RestoreBundlePath != spec.RestoreBundlePath || intent.SourceImageDirectory != spec.SourceImageDirectory || intent.InventoryPath != spec.InventoryPath || intent.ReleasedAt != spec.ReleaseAt.UTC().Format(time.RFC3339) || !reflect.DeepEqual(intent.AuthorityDirectories, spec.AuthorityDirectories) || !reflect.DeepEqual(intent.StateDirectories, spec.StateDirectories) || !bytes.Equal(intent.Artifacts.AuthorityMigration, authorityRaw) || !bytes.Equal(intent.Artifacts.TargetManifest, targetRaw) {
			return zero, ErrMigrationFork
		}
		if err := validateFirstStartActivationTransitionCurrent(ctx, path, intent, false); err != nil {
			return zero, err
		}
		raw, err := MarshalHashiCorpFirstStartActivationTransitionIntent(intent)
		if err != nil {
			return zero, err
		}
		if err := ensureFirstStartServingReleaseDurable(ctx, path, raw, MaxHashiCorpFirstStartActivationTransitionBytes, ops.Durability); err != nil {
			return zero, err
		}
		return intent, nil
	} else if !errors.Is(err, os.ErrNotExist) {
		return zero, err
	}
	intent, err := collectFirstStartActivationTransitionIntent(ctx, spec)
	if err != nil {
		return zero, err
	}
	// This second complete static/absence check closes the local collection
	// window before any publication. It supplies no distributed agreement.
	if err := validateFirstStartActivationTransitionCurrent(ctx, path, intent, true); err != nil {
		return zero, err
	}
	raw, err := MarshalHashiCorpFirstStartActivationTransitionIntent(intent)
	if err != nil {
		return zero, err
	}
	if err := publishFirstStartServingReleaseFile(path, raw, MaxHashiCorpFirstStartActivationTransitionBytes, ops.Durability); err != nil {
		return zero, err
	}
	if err := ensureFirstStartServingReleaseDurable(ctx, path, raw, MaxHashiCorpFirstStartActivationTransitionBytes, ops.Durability); err != nil {
		return zero, err
	}
	return intent, nil
}

// ResumeHashiCorpFirstStartActivationTransition publishes the exact historical
// inventory and conversion evidence before any activation release. It does
// not Inspect, wait for Complete, collect proof, or grant product serving.
func ResumeHashiCorpFirstStartActivationTransition(ctx context.Context, path string, authorityDirectories, stateDirectories map[string]string) (HashiCorpFirstStartActivationTransitionResult, error) {
	return resumeHashiCorpFirstStartActivationTransition(ctx, path, authorityDirectories, stateDirectories, defaultFirstStartActivationTransitionIO())
}

func resumeHashiCorpFirstStartActivationTransition(ctx context.Context, path string, authorityDirectories, stateDirectories map[string]string, ops firstStartActivationTransitionIO) (HashiCorpFirstStartActivationTransitionResult, error) {
	var zero HashiCorpFirstStartActivationTransitionResult
	if err := servingReleaseContext(ctx); err != nil {
		return zero, err
	}
	roots, err := ownFirstStartServingReleaseDirectories(ctx, authorityDirectories)
	if err != nil {
		return zero, err
	}
	states, err := ownFirstStartServingReleaseDirectories(ctx, stateDirectories)
	if err != nil {
		return zero, err
	}
	path, err = firstStartServingReleasePlanPath(path, roots)
	if err != nil {
		return zero, err
	}
	intent, err := LoadHashiCorpFirstStartActivationTransitionIntent(path)
	if err != nil {
		return zero, err
	}
	if !reflect.DeepEqual(roots, intent.AuthorityDirectories) || !reflect.DeepEqual(states, intent.StateDirectories) {
		return zero, ErrMigrationMismatch
	}
	if err := validateFirstStartActivationTransitionCurrent(ctx, path, intent, false); err != nil {
		return zero, err
	}
	raw, err := MarshalHashiCorpFirstStartActivationTransitionIntent(intent)
	if err != nil {
		return zero, err
	}
	if err := ensureFirstStartServingReleaseDurable(ctx, path, raw, MaxHashiCorpFirstStartActivationTransitionBytes, ops.Durability); err != nil {
		return zero, err
	}
	publish := func(path string, raw []byte) error {
		if err := servingReleaseContext(ctx); err != nil {
			return err
		}
		if err := publishFirstStartServingReleaseFile(path, raw, MaxHashiCorpFirstStartActivationTransitionBytes, ops.Durability); err != nil {
			return err
		}
		return ensureFirstStartServingReleaseDurable(ctx, path, raw, MaxHashiCorpFirstStartActivationTransitionBytes, ops.Durability)
	}
	if err := publish(intent.InventoryPath, intent.Artifacts.CompletedInventory); err != nil {
		return zero, err
	}
	ids := firstStartServingReleaseIDs(roots)
	// Finish evidence on every member before permitting any member activation.
	for _, id := range ids {
		root := roots[id]
		for _, item := range firstStartActivationTransitionEvidence(intent, root) {
			if err := publish(item.path, item.raw); err != nil {
				return zero, err
			}
		}
	}
	for _, id := range ids {
		if err := servingReleaseContext(ctx); err != nil {
			return zero, err
		}
		releasePath := HashiCorpFirstStartActivationReleasePath(roots[id])
		if err := ops.PublishRelease(releasePath, append([]byte(nil), intent.Artifacts.ActivationRelease...)); err != nil {
			return zero, err
		}
		if err := ensureFirstStartServingReleaseDurable(ctx, releasePath, intent.Artifacts.ActivationRelease, maxHashicorpFirstStartActivationBytes, ops.Durability); err != nil {
			return zero, err
		}
	}
	if err := validateFirstStartActivationTransitionCurrent(ctx, path, intent, false); err != nil {
		return zero, err
	}
	if err := servingReleaseContext(ctx); err != nil {
		return zero, err
	}
	return HashiCorpFirstStartActivationTransitionResult{Version: 1, IntentSHA256: intent.SHA256, Members: len(ids), ActivationReleased: true}, nil
}

type firstStartActivationTransitionFile struct {
	path string
	raw  []byte
}

func firstStartActivationTransitionEvidence(intent HashiCorpFirstStartActivationTransitionIntent, root string) []firstStartActivationTransitionFile {
	return []firstStartActivationTransitionFile{
		{AuthorityConversionReceiptPath(root), intent.Artifacts.Receipt},
		{AuthorityConversionInventoryPath(root), intent.Artifacts.CompletedInventory},
		{HashiCorpTargetManifestPath(root), intent.Artifacts.TargetManifest},
	}
}
