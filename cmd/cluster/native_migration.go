package clusterruntime

// This file contains the operator-owned half of a HashiCorp migration.  It
// deliberately has no dependency on namespace, placement or writer-lease
// implementations: the caller supplies stopped native database paths and an
// Authority cut already checked by the Authority migration gate.

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	clusterauthority "github.com/lfhy/compactfs/fs/cluster/authority"
	"github.com/lfhy/compactfs/utils"
)

const (
	nativeMigrationFormat    = "compactfs-native-migration"
	nativeMigrationVersion   = uint32(1)
	nativeMigrationFile      = "native-migration.json"
	nativeMigrationMaxBytes  = int64(256 << 10)
	nativeMigrationPhasePlan = "prepared"
	nativeMigrationPhaseDone = "target_installed"
	nativeMigrationPhaseRoll = "rollback_closed"
)

var (
	ErrNativeMigration = errors.New("native domain migration rejected")
)

// NativeMigrationDomainSpec is the operator's stopped-source input. Target
// is relative to the fresh destination directory and must not escape it.
// Applied is the native watermark observed at the Authority cut.
type NativeMigrationDomainSpec struct {
	Name       string
	SourcePath string
	Target     string
	Applied    uint64
}

// NativeMigrationCut binds the native bundle to a previously verified
// Authority migration cut. AuthorityDigest is the source manifest digest;
// ValidateNativeMigrationCutAgainstAuthorityManifest verifies the digest and
// every cut field against the canonical Authority manifest before planning.
type NativeMigrationCut struct {
	ClusterID       string `json:"cluster_id"`
	NodeID          string `json:"node_id"`
	Incarnation     string `json:"incarnation"`
	Epoch           uint64 `json:"epoch"`
	Last            uint64 `json:"last"`
	Committed       uint64 `json:"committed"`
	Applied         uint64 `json:"applied"`
	HeadHash        string `json:"head_hash"`
	AuthorityDigest string `json:"authority_digest"`
}

type NativeMigrationDomain struct {
	Name       string `json:"name"`
	SourcePath string `json:"source_path"`
	Target     string `json:"target"`
	Applied    uint64 `json:"applied"`
	Size       int64  `json:"size"`
	Mode       uint32 `json:"mode"`
	SHA256     string `json:"sha256"`
}

// NativeMigrationManifest is a strict, canonical operator evidence record.
// It records file bytes and watermarks; it is not an Authority commit and does
// not by itself authorize either old or new writers.
type NativeMigrationManifest struct {
	Format        string                  `json:"format"`
	FormatVersion uint32                  `json:"format_version"`
	MigrationID   string                  `json:"migration_id"`
	Source        NativeMigrationCut      `json:"source"`
	Domains       []NativeMigrationDomain `json:"domains"`
	CreatedAt     string                  `json:"created_at"`
	Phase         string                  `json:"phase"`
}

// MigrationBundle is the evidence returned by ValidateMigrationBundle. Both
// destinations have been checked against the same stable Authority cut, but
// no service configuration or consensus marker is changed by validation.
type MigrationBundle struct {
	Authority clusterauthority.AuthorityMigrationManifest
	Native    NativeMigrationManifest
	HashiCorp *HashiCorpTargetBundle
}

// HashiCorpTargetPreflight identifies the operator-published target state
// records required before a HashiCorp rollout can start. The state directories
// are keyed by target member ID and are inspected read-only.
type HashiCorpTargetPreflight struct {
	ManifestPath     string
	InventoryPath    string
	StateDirectories map[string]string
}

// HashiCorpTargetBundle is validation evidence only. It does not import a
// WAL, start Raft, or prove that a target can serve traffic.
type HashiCorpTargetBundle struct {
	Manifest  clusterauthority.HashiCorpTargetManifest
	Inventory clusterauthority.HashiCorpTargetStateInventory
}

// ValidateMigrationBundle is the final offline preflight before an operator
// switches a stopped service to a prepared migration target. It rereads the
// source Authority directory, validates the prepared Authority destination,
// and checks the native manifest, source files, and target bytes against that
// same cut. HashiCorp destinations must use
// ValidateMigrationBundleWithHashiCorpTarget so a caller cannot accidentally
// skip the target-state inventory. It cannot prove process fencing or client
// quiescence; callers must establish those externally before starting the
// destination.
func ValidateMigrationBundle(authoritySourceDirectory, authorityDestinationDirectory, nativeManifestPath, nativeDestinationDirectory string, destination clusterauthority.MigrationEngine) (MigrationBundle, error) {
	if destination.Engine == clusterauthority.EngineHashiCorpRaft {
		return MigrationBundle{}, fmt.Errorf("%w: HashiCorp destinations require target state preflight", ErrNativeMigration)
	}
	return validateMigrationBundle(authoritySourceDirectory, authorityDestinationDirectory, nativeManifestPath, nativeDestinationDirectory, destination, nil)
}

// ValidateMigrationBundleWithHashiCorpTarget extends the ordinary offline
// preflight with a canonical HashiCorp target manifest and per-member state
// inventory. Every member directory is rehashed before the bundle is accepted.
// It remains a fail-closed inspection: no target state is copied or started.
func ValidateMigrationBundleWithHashiCorpTarget(authoritySourceDirectory, authorityDestinationDirectory, nativeManifestPath, nativeDestinationDirectory string, destination clusterauthority.MigrationEngine, target HashiCorpTargetPreflight) (MigrationBundle, error) {
	return validateMigrationBundle(authoritySourceDirectory, authorityDestinationDirectory, nativeManifestPath, nativeDestinationDirectory, destination, &target)
}

// ValidateMigrationBundleForHashiCorpFirstStart validates the source cut and
// native destination for a fresh HashiCorp Authority root set. Unlike the
// ordinary bundle validator it does not require authorityDestinationDirectory
// to contain an authority.db; each target member creates its local database on
// first start after the manifest-only root has been staged.
func ValidateMigrationBundleForHashiCorpFirstStart(authoritySourceDirectory, nativeManifestPath, nativeDestinationDirectory string, destination clusterauthority.MigrationEngine) (MigrationBundle, error) {
	if destination.Engine != clusterauthority.EngineHashiCorpRaft {
		return MigrationBundle{}, fmt.Errorf("%w: fresh first-start bundle requires HashiCorp destination", ErrNativeMigration)
	}
	authorityManifest, err := clusterauthority.ValidateAuthorityMigrationSource(authoritySourceDirectory, destination.Engine)
	if err != nil {
		return MigrationBundle{}, err
	}
	return validateNativeMigrationBundle(authorityManifest, nativeManifestPath, nativeDestinationDirectory, destination)
}

func validateMigrationBundle(authoritySourceDirectory, authorityDestinationDirectory, nativeManifestPath, nativeDestinationDirectory string, destination clusterauthority.MigrationEngine, target *HashiCorpTargetPreflight) (MigrationBundle, error) {
	var bundle MigrationBundle
	authorityManifest, err := clusterauthority.ValidatePreparedAuthorityMigration(authoritySourceDirectory, authorityDestinationDirectory, destination.Engine)
	if err != nil {
		return bundle, err
	}
	bundle, err = validateNativeMigrationBundle(authorityManifest, nativeManifestPath, nativeDestinationDirectory, destination)
	if err != nil {
		return bundle, err
	}
	if target == nil {
		return bundle, nil
	}
	manifest, err := validateHashiCorpTargetPreflight(authorityManifest, destination, *target)
	if err != nil {
		return MigrationBundle{}, err
	}
	bundle.HashiCorp = &HashiCorpTargetBundle{Manifest: manifest.Manifest, Inventory: manifest.Inventory}
	return bundle, nil
}

func validateNativeMigrationBundle(authorityManifest clusterauthority.AuthorityMigrationManifest, nativeManifestPath, nativeDestinationDirectory string, destination clusterauthority.MigrationEngine) (MigrationBundle, error) {
	var bundle MigrationBundle
	nativeSourceManifest, err := readNativeMigrationManifest(nativeManifestPath)
	if err != nil {
		return bundle, err
	}
	nativeDestinationDirectory, err = filepath.Abs(nativeDestinationDirectory)
	if err != nil {
		return bundle, err
	}
	if err := validateNativeMigrationPaths(nativeSourceManifest, nativeDestinationDirectory); err != nil {
		return bundle, err
	}
	nativeManifest, err := readNativeMigrationManifest(filepath.Join(nativeDestinationDirectory, nativeMigrationFile))
	if err != nil {
		return bundle, err
	}
	if nativeSourceManifest.MigrationID != nativeManifest.MigrationID {
		return bundle, fmt.Errorf("%w: source and destination native migration ids differ", ErrNativeMigration)
	}
	if nativeManifest.Phase != nativeMigrationPhaseDone {
		return bundle, fmt.Errorf("%w: native destination phase %q is not installed", ErrNativeMigration, nativeManifest.Phase)
	}
	if err := ValidateNativeMigrationCutAgainstAuthorityManifest(nativeManifest.Source, authorityManifest, destination); err != nil {
		return bundle, err
	}
	if err := validateNativeSources(nativeSourceManifest); err != nil {
		return bundle, err
	}
	if err := verifyNativeDestination(nativeDestinationDirectory, nativeManifest); err != nil {
		return bundle, err
	}
	return MigrationBundle{Authority: authorityManifest, Native: nativeManifest}, nil
}

type validatedHashiCorpTargetPreflight struct {
	Manifest  clusterauthority.HashiCorpTargetManifest
	Inventory clusterauthority.HashiCorpTargetStateInventory
}

func validateHashiCorpTargetPreflight(authorityManifest clusterauthority.AuthorityMigrationManifest, destination clusterauthority.MigrationEngine, target HashiCorpTargetPreflight) (validatedHashiCorpTargetPreflight, error) {
	var result validatedHashiCorpTargetPreflight
	if destination.Engine != clusterauthority.EngineHashiCorpRaft || target.ManifestPath == "" || target.InventoryPath == "" {
		return result, fmt.Errorf("%w: HashiCorp target preflight requires hashicorp destination, manifest and inventory", ErrNativeMigration)
	}
	manifest, err := clusterauthority.LoadHashiCorpTargetManifest(target.ManifestPath)
	if err != nil {
		return result, err
	}
	if err := clusterauthority.ValidateHashiCorpTargetManifestForAuthority(manifest, authorityManifest); err != nil {
		return result, err
	}
	inventory, err := clusterauthority.LoadHashiCorpTargetStateInventory(target.InventoryPath, manifest)
	if err != nil {
		return result, err
	}
	if len(target.StateDirectories) == 0 {
		return result, fmt.Errorf("%w: HashiCorp target state directories are required", ErrNativeMigration)
	}
	if err := clusterauthority.ValidateHashiCorpTargetState(manifest, inventory, target.StateDirectories); err != nil {
		return result, err
	}
	result.Manifest, result.Inventory = manifest, inventory
	return result, nil
}

// ValidateNativeMigrationCutAgainstAuthorityManifest verifies that the native
// bundle names the exact stable cut published by Authority. The native bundle
// stores only a digest string; checking its shape alone would allow a caller to
// bind files to a different Authority history. The manifest must have been
// loaded through authority.LoadAuthorityMigrationManifest so its canonical
// JSON and source digest have already been verified.
func ValidateNativeMigrationCutAgainstAuthorityManifest(cut NativeMigrationCut, authorityManifest clusterauthority.AuthorityMigrationManifest, destination clusterauthority.MigrationEngine) error {
	if err := validateNativeCut(cut); err != nil {
		return err
	}
	if authorityManifest.Destination != destination {
		return fmt.Errorf("%w: Authority destination %s/v%d does not match requested %s/v%d", ErrNativeMigration,
			authorityManifest.Destination.Engine, authorityManifest.Destination.Version, destination.Engine, destination.Version)
	}
	source := authorityManifest.Source
	if cut.ClusterID != source.ClusterID || cut.NodeID != source.NodeID || cut.Incarnation != source.Incarnation ||
		cut.Epoch != source.Epoch || cut.Last != source.Last || cut.Committed != source.Committed ||
		cut.Applied != source.Applied || cut.HeadHash != source.HeadHash {
		return fmt.Errorf("%w: native cut differs from the published Authority source cut", ErrNativeMigration)
	}
	if cut.AuthorityDigest != authorityManifest.SourceDigest {
		return fmt.Errorf("%w: native cut Authority digest differs from the published source digest", ErrNativeMigration)
	}
	return nil
}

// PlanNativeMigrationFromAuthority binds native files to a canonical
// Authority migration manifest before publishing the native bundle. It is the
// safe operator entry point for a combined cut; PlanNativeMigration remains a
// lower-level helper for callers that already obtained and checked a cut.
func PlanNativeMigrationFromAuthority(manifestPath, authorityDirectory string, destination clusterauthority.MigrationEngine, specs []NativeMigrationDomainSpec, now time.Time) (NativeMigrationManifest, error) {
	authorityManifest, err := clusterauthority.LoadAuthorityMigrationManifest(authorityDirectory)
	if err != nil {
		return NativeMigrationManifest{}, err
	}
	cut := NativeMigrationCut{
		ClusterID: authorityManifest.Source.ClusterID, NodeID: authorityManifest.Source.NodeID,
		Incarnation: authorityManifest.Source.Incarnation, Epoch: authorityManifest.Source.Epoch,
		Last: authorityManifest.Source.Last, Committed: authorityManifest.Source.Committed,
		Applied: authorityManifest.Source.Applied, HeadHash: authorityManifest.Source.HeadHash,
		AuthorityDigest: authorityManifest.SourceDigest,
	}
	if err := ValidateNativeMigrationCutAgainstAuthorityManifest(cut, authorityManifest, destination); err != nil {
		return NativeMigrationManifest{}, err
	}
	return PlanNativeMigration(manifestPath, cut, specs, now)
}

// PlanNativeMigration locks every source database, records its digest and
// publishes a no-replace manifest. It never writes a destination database.
func PlanNativeMigration(manifestPath string, cut NativeMigrationCut, specs []NativeMigrationDomainSpec, now time.Time) (NativeMigrationManifest, error) {
	var empty NativeMigrationManifest
	manifestPath, err := filepath.Abs(manifestPath)
	if err != nil {
		return empty, err
	}
	if err := rejectNativeMigrationPathSymlinks(manifestPath); err != nil {
		return empty, fmt.Errorf("%w: manifest path: %v", ErrNativeMigration, err)
	}
	if err := validateNativeCut(cut); err != nil {
		return empty, err
	}
	domains, err := inspectNativeSources(specs)
	if err != nil {
		return empty, err
	}
	manifest := NativeMigrationManifest{Format: nativeMigrationFormat, FormatVersion: nativeMigrationVersion, Source: cut, Domains: domains, CreatedAt: now.UTC().Format(time.RFC3339), Phase: nativeMigrationPhasePlan}
	manifest.MigrationID = nativeMigrationID(manifest)
	if err := validateNativeManifest(manifest); err != nil {
		return empty, err
	}
	if existing, err := readNativeMigrationManifest(manifestPath); err == nil {
		if existing.MigrationID != manifest.MigrationID {
			return empty, fmt.Errorf("%w: manifest already describes another migration", ErrNativeMigration)
		}
		return existing, nil
	} else if !errors.Is(err, os.ErrNotExist) {
		return empty, err
	}
	if err := publishNativeManifest(manifestPath, manifest); err != nil {
		return empty, err
	}
	return manifest, nil
}

// ExecuteNativeMigration copies the stopped source files into a fresh sibling
// staging directory, verifies every copied byte, then publishes one directory
// rename. Existing destinations are accepted only when their manifest and all
// domain digests are identical.
func ExecuteNativeMigration(manifestPath, destinationDirectory string) (NativeMigrationManifest, error) {
	manifest, err := readNativeMigrationManifest(manifestPath)
	if err != nil {
		return NativeMigrationManifest{}, err
	}
	destinationDirectory, err = filepath.Abs(destinationDirectory)
	if err != nil {
		return NativeMigrationManifest{}, err
	}
	if err := validateNativeManifest(manifest); err != nil {
		return NativeMigrationManifest{}, err
	}
	if err := validateNativeMigrationPaths(manifest, destinationDirectory); err != nil {
		return NativeMigrationManifest{}, err
	}
	if manifest.Phase != nativeMigrationPhasePlan {
		return NativeMigrationManifest{}, fmt.Errorf("%w: source manifest phase %q is not prepared", ErrNativeMigration, manifest.Phase)
	}
	releases, err := lockNativeSources(manifest.Domains)
	if err != nil {
		return NativeMigrationManifest{}, err
	}
	defer releaseLocks(releases)
	if info, statErr := os.Lstat(destinationDirectory); statErr == nil {
		if !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
			return NativeMigrationManifest{}, fmt.Errorf("%w: destination is not a regular directory", ErrNativeMigration)
		}
		got, err := readNativeMigrationManifest(filepath.Join(destinationDirectory, nativeMigrationFile))
		if err != nil || got.MigrationID != manifest.MigrationID {
			if err == nil {
				err = fmt.Errorf("migration id differs")
			}
			return NativeMigrationManifest{}, fmt.Errorf("%w: existing destination mismatch: %v", ErrNativeMigration, err)
		}
		if err := verifyNativeDestination(destinationDirectory, manifest); err != nil {
			return NativeMigrationManifest{}, err
		}
		return got, nil
	} else if !errors.Is(statErr, os.ErrNotExist) {
		return NativeMigrationManifest{}, fmt.Errorf("%w: inspect destination: %v", ErrNativeMigration, statErr)
	}
	parent := filepath.Dir(destinationDirectory)
	if err := os.MkdirAll(parent, 0700); err != nil {
		return NativeMigrationManifest{}, err
	}
	stage := destinationDirectory + ".compactfs-native-migration-" + manifest.MigrationID
	if info, statErr := os.Lstat(stage); statErr == nil {
		if !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
			return NativeMigrationManifest{}, fmt.Errorf("%w: staging path is not a regular directory", ErrNativeMigration)
		}
		if err := verifyNativeDestination(stage, manifest); err != nil {
			return NativeMigrationManifest{}, err
		}
	} else if errors.Is(statErr, os.ErrNotExist) {
		if err := os.Mkdir(stage, 0700); err != nil {
			return NativeMigrationManifest{}, err
		}
		if err := copyNativeDomains(stage, manifest); err != nil {
			return NativeMigrationManifest{}, err
		}
		if err := publishNativeManifest(filepath.Join(stage, nativeMigrationFile), manifestWithPhase(manifest, nativeMigrationPhaseDone)); err != nil {
			return NativeMigrationManifest{}, err
		}
		if err := utils.SyncDir(stage); err != nil {
			return NativeMigrationManifest{}, err
		}
	} else {
		return NativeMigrationManifest{}, fmt.Errorf("%w: inspect staging path: %v", ErrNativeMigration, statErr)
	}
	if err := os.Rename(stage, destinationDirectory); err != nil {
		return NativeMigrationManifest{}, fmt.Errorf("%w: publish destination: %v", ErrNativeMigration, err)
	}
	if err := utils.SyncDir(parent); err != nil {
		return NativeMigrationManifest{}, fmt.Errorf("%w: sync destination parent: %v", ErrNativeMigration, err)
	}
	return manifestWithPhase(manifest, nativeMigrationPhaseDone), nil
}

// RollbackNativeMigration moves an unserved destination into quarantine. The
// caller must prove the target accepted no client writes before invoking it;
// the bundle can prove bytes, but not process fencing or client history.
func RollbackNativeMigration(destinationDirectory, quarantineDirectory string) (NativeMigrationManifest, error) {
	destinationDirectory, err := filepath.Abs(destinationDirectory)
	if err != nil {
		return NativeMigrationManifest{}, err
	}
	quarantineDirectory, err = filepath.Abs(quarantineDirectory)
	if err != nil {
		return NativeMigrationManifest{}, err
	}
	if err := validateNativeMigrationPathPair("destination", destinationDirectory, "quarantine", quarantineDirectory); err != nil {
		return NativeMigrationManifest{}, err
	}
	manifest, err := readNativeMigrationManifest(filepath.Join(destinationDirectory, nativeMigrationFile))
	if err != nil {
		return NativeMigrationManifest{}, err
	}
	if manifest.Phase != nativeMigrationPhaseDone {
		return NativeMigrationManifest{}, fmt.Errorf("%w: destination phase %q is not rollback eligible", ErrNativeMigration, manifest.Phase)
	}
	if _, err := os.Lstat(quarantineDirectory); err == nil {
		return NativeMigrationManifest{}, fmt.Errorf("%w: quarantine already exists", ErrNativeMigration)
	} else if !errors.Is(err, os.ErrNotExist) {
		return NativeMigrationManifest{}, err
	}
	if err := verifyNativeDestination(destinationDirectory, manifest); err != nil {
		return NativeMigrationManifest{}, err
	}
	if err := os.Rename(destinationDirectory, quarantineDirectory); err != nil {
		return NativeMigrationManifest{}, fmt.Errorf("%w: quarantine destination: %v", ErrNativeMigration, err)
	}
	if err := utils.SyncDir(filepath.Dir(quarantineDirectory)); err != nil {
		return NativeMigrationManifest{}, err
	}
	closed := manifestWithPhase(manifest, nativeMigrationPhaseRoll)
	if err := replaceNativeManifest(filepath.Join(quarantineDirectory, nativeMigrationFile), closed); err != nil {
		return NativeMigrationManifest{}, err
	}
	return closed, nil
}

func manifestWithPhase(manifest NativeMigrationManifest, phase string) NativeMigrationManifest {
	manifest.Phase = phase
	return manifest
}

func inspectNativeSources(specs []NativeMigrationDomainSpec) ([]NativeMigrationDomain, error) {
	return inspectNativeSourcesWithLock(specs, true)
}

// inspectNativeSourcesUnlocked hashes the same files without taking the
// per-source state locks. It is only for callers that already hold a stronger
// barrier (an owner Files.Quiesce) and that will later prove equality by
// re-planning the stopped files under the normal exclusive locks.
func inspectNativeSourcesUnlocked(specs []NativeMigrationDomainSpec) ([]NativeMigrationDomain, error) {
	return inspectNativeSourcesWithLock(specs, false)
}

func inspectNativeSourcesWithLock(specs []NativeMigrationDomainSpec, lock bool) ([]NativeMigrationDomain, error) {
	if len(specs) == 0 {
		return nil, fmt.Errorf("%w: no native domains", ErrNativeMigration)
	}
	ordered := append([]NativeMigrationDomainSpec(nil), specs...)
	sort.Slice(ordered, func(i, j int) bool { return ordered[i].Name < ordered[j].Name })
	var releases []func()
	if lock {
		var err error
		releases, err = lockNativeSpecSources(ordered)
		if err != nil {
			return nil, err
		}
		defer releaseLocks(releases)
	}
	domains := make([]NativeMigrationDomain, 0, len(ordered))
	seenName, seenTarget := map[string]bool{}, map[string]bool{}
	for _, spec := range ordered {
		if spec.Name == "" || seenName[spec.Name] {
			return nil, fmt.Errorf("%w: duplicate or empty native domain name", ErrNativeMigration)
		}
		target, err := cleanNativeRelativePath(spec.Target)
		if err != nil || seenTarget[target] {
			return nil, fmt.Errorf("%w: invalid or duplicate target %q", ErrNativeMigration, spec.Target)
		}
		seenName[spec.Name], seenTarget[target] = true, true
		source, err := filepath.Abs(spec.SourcePath)
		if err != nil {
			return nil, err
		}
		if err := rejectNativeMigrationPathSymlinks(source); err != nil {
			return nil, fmt.Errorf("%w: source path: %v", ErrNativeMigration, err)
		}
		file, info, err := openNativeRegularFile(source)
		if err != nil {
			return nil, fmt.Errorf("%w: inspect %s: %v", ErrNativeMigration, source, err)
		}
		sum, hashErr := nativeFileSHA256File(source, file, info)
		closeErr := file.Close()
		if err := errors.Join(hashErr, closeErr); err != nil {
			return nil, fmt.Errorf("%w: hash source %s: %v", ErrNativeMigration, source, err)
		}
		domains = append(domains, NativeMigrationDomain{Name: spec.Name, SourcePath: source, Target: target, Applied: spec.Applied, Size: info.Size(), Mode: uint32(info.Mode().Perm()), SHA256: sum})
	}
	return domains, nil
}

func lockNativeSpecSources(specs []NativeMigrationDomainSpec) ([]func(), error) {
	domains := make([]NativeMigrationDomain, len(specs))
	for i, spec := range specs {
		if err := rejectNativeMigrationPathSymlinks(spec.SourcePath); err != nil {
			return nil, fmt.Errorf("%w: source path: %v", ErrNativeMigration, err)
		}
		domains[i] = NativeMigrationDomain{SourcePath: spec.SourcePath}
	}
	return lockNativeSources(domains)
}

func lockNativeSources(domains []NativeMigrationDomain) ([]func(), error) {
	paths := make([]string, 0, len(domains))
	seen := map[string]bool{}
	for _, domain := range domains {
		path, err := filepath.Abs(domain.SourcePath)
		if err != nil {
			return nil, err
		}
		if err := rejectNativeMigrationPathSymlinks(path); err != nil {
			return nil, fmt.Errorf("%w: source path: %v", ErrNativeMigration, err)
		}
		if !seen[path] {
			seen[path] = true
			paths = append(paths, path)
		}
	}
	sort.Strings(paths)
	releases := make([]func(), 0, len(paths))
	for _, path := range paths {
		release, err := utils.LockState(path)
		if err != nil {
			releaseLocks(releases)
			return nil, fmt.Errorf("%w: source %s is owned by another process: %v", ErrNativeMigration, path, err)
		}
		releases = append(releases, release)
	}
	return releases, nil
}

func releaseLocks(releases []func()) {
	for i := len(releases) - 1; i >= 0; i-- {
		releases[i]()
	}
}

func copyNativeDomains(stage string, manifest NativeMigrationManifest) error {
	for _, domain := range manifest.Domains {
		if err := copyNativeFile(domain.SourcePath, filepath.Join(stage, domain.Target), domain); err != nil {
			return err
		}
	}
	return verifyNativeDestination(stage, manifest)
}

func copyNativeFile(source, destination string, domain NativeMigrationDomain) error {
	if err := os.MkdirAll(filepath.Dir(destination), 0700); err != nil {
		return err
	}
	in, info, err := openNativeRegularFile(source)
	if err != nil {
		return fmt.Errorf("%w: open source %s: %v", ErrNativeMigration, source, err)
	}
	defer in.Close()
	if info.Size() != domain.Size || uint32(info.Mode().Perm()) != domain.Mode {
		return fmt.Errorf("%w: source metadata changed for %s", ErrNativeMigration, domain.Name)
	}
	tmp, err := os.CreateTemp(filepath.Dir(destination), ".native-migration-*")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	defer os.Remove(tmpName)
	if err := tmp.Chmod(os.FileMode(domain.Mode)); err != nil {
		_ = tmp.Close()
		return err
	}
	copyErr := func() error {
		written, err := io.Copy(tmp, in)
		if err != nil {
			return err
		}
		after, err := in.Stat()
		if err != nil {
			return err
		}
		if written != info.Size() || after.Size() != info.Size() {
			return errors.New("source changed while copying")
		}
		return nil
	}()
	syncErr := tmp.Sync()
	closeErr := tmp.Close()
	if err := errors.Join(copyErr, syncErr, closeErr); err != nil {
		return fmt.Errorf("%w: copy %s: %v", ErrNativeMigration, source, err)
	}
	if err := os.Rename(tmpName, destination); err != nil {
		return fmt.Errorf("%w: publish %s: %v", ErrNativeMigration, destination, err)
	}
	return nil
}

func verifyNativeDestination(directory string, manifest NativeMigrationManifest) error {
	expected := map[string]bool{nativeMigrationFile: true}
	for _, domain := range manifest.Domains {
		expected[domain.Target] = true
	}
	err := filepath.WalkDir(directory, func(path string, entry os.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if path == directory {
			return nil
		}
		rel, err := filepath.Rel(directory, path)
		if err != nil {
			return err
		}
		if entry.Type()&os.ModeSymlink != 0 {
			return fmt.Errorf("%w: symlink in destination %s", ErrNativeMigration, rel)
		}
		if !entry.IsDir() && !expected[rel] {
			return fmt.Errorf("%w: unexpected destination file %s", ErrNativeMigration, rel)
		}
		return nil
	})
	if err != nil {
		return err
	}
	for _, domain := range manifest.Domains {
		path, err := safeNativeJoin(directory, domain.Target)
		if err != nil {
			return err
		}
		info, err := os.Lstat(path)
		if err != nil {
			return fmt.Errorf("%w: inspect destination %s: %v", ErrNativeMigration, path, err)
		}
		if !info.Mode().IsRegular() || info.Mode()&os.ModeSymlink != 0 || info.Size() != domain.Size || uint32(info.Mode().Perm()) != domain.Mode {
			return fmt.Errorf("%w: destination metadata mismatch for %s", ErrNativeMigration, domain.Name)
		}
		sum, err := nativeFileSHA256(path)
		if err != nil || sum != domain.SHA256 {
			return fmt.Errorf("%w: destination digest mismatch for %s", ErrNativeMigration, domain.Name)
		}
	}
	return nil
}

func validateNativeSources(manifest NativeMigrationManifest) error {
	releases, err := lockNativeSources(manifest.Domains)
	if err != nil {
		return err
	}
	defer releaseLocks(releases)
	for _, domain := range manifest.Domains {
		if err := rejectNativeMigrationPathSymlinks(domain.SourcePath); err != nil {
			return fmt.Errorf("%w: source path: %v", ErrNativeMigration, err)
		}
		file, info, err := openNativeRegularFile(domain.SourcePath)
		if err != nil {
			return fmt.Errorf("%w: inspect native source %s: %v", ErrNativeMigration, domain.Name, err)
		}
		if info.Size() != domain.Size || uint32(info.Mode().Perm()) != domain.Mode {
			_ = file.Close()
			return fmt.Errorf("%w: native source metadata changed for %s", ErrNativeMigration, domain.Name)
		}
		sum, hashErr := nativeFileSHA256File(domain.SourcePath, file, info)
		closeErr := file.Close()
		if err := errors.Join(hashErr, closeErr); err != nil || sum != domain.SHA256 {
			return fmt.Errorf("%w: native source digest changed for %s", ErrNativeMigration, domain.Name)
		}
	}
	return nil
}

func nativeFileSHA256(path string) (string, error) {
	f, info, err := openNativeRegularFile(path)
	if err != nil {
		return "", fmt.Errorf("%w: open %s: %v", ErrNativeMigration, path, err)
	}
	defer f.Close()
	return nativeFileSHA256File(path, f, info)
}

func nativeFileSHA256File(path string, f *os.File, before os.FileInfo) (string, error) {
	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		return "", fmt.Errorf("%w: hash %s: %v", ErrNativeMigration, path, err)
	}
	after, err := f.Stat()
	if err != nil {
		return "", fmt.Errorf("%w: stat %s after hash: %v", ErrNativeMigration, path, err)
	}
	if !after.Mode().IsRegular() || after.Size() != before.Size() {
		return "", fmt.Errorf("%w: source %s changed while hashing", ErrNativeMigration, path)
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

func validateNativeCut(cut NativeMigrationCut) error {
	if cut.ClusterID == "" || cut.NodeID == "" || cut.Incarnation == "" || cut.Epoch == 0 || !isNativeLowerHex(cut.AuthorityDigest, 64) {
		return fmt.Errorf("%w: incomplete Authority cut identity", ErrNativeMigration)
	}
	if cut.Applied > cut.Committed || cut.Committed > cut.Last {
		return fmt.Errorf("%w: inconsistent Authority cut watermarks", ErrNativeMigration)
	}
	if cut.Applied != cut.Committed || cut.Committed != cut.Last {
		return fmt.Errorf("%w: Authority cut must be stable (last=%d committed=%d applied=%d)", ErrNativeMigration, cut.Last, cut.Committed, cut.Applied)
	}
	if cut.Last == 0 {
		if cut.HeadHash != "" {
			return fmt.Errorf("%w: empty Authority cut must not carry a head hash", ErrNativeMigration)
		}
	} else if !isNativeLowerHex(cut.HeadHash, 32) && !isNativeLowerHex(cut.HeadHash, 64) {
		return fmt.Errorf("%w: non-empty Authority cut requires a head hash", ErrNativeMigration)
	}
	return nil
}

func validateNativeManifest(manifest NativeMigrationManifest) error {
	if manifest.Format != nativeMigrationFormat || manifest.FormatVersion != nativeMigrationVersion || manifest.MigrationID == "" || manifest.Phase != nativeMigrationPhasePlan && manifest.Phase != nativeMigrationPhaseDone && manifest.Phase != nativeMigrationPhaseRoll {
		return fmt.Errorf("%w: invalid native migration header", ErrNativeMigration)
	}
	if err := validateNativeCut(manifest.Source); err != nil {
		return err
	}
	createdAt, err := time.Parse(time.RFC3339, manifest.CreatedAt)
	if err != nil {
		return fmt.Errorf("%w: invalid creation time", ErrNativeMigration)
	}
	if createdAt.UTC().Format(time.RFC3339) != manifest.CreatedAt {
		return fmt.Errorf("%w: creation time is not canonical UTC", ErrNativeMigration)
	}
	if len(manifest.Domains) == 0 {
		return fmt.Errorf("%w: no native domains", ErrNativeMigration)
	}
	seenName, seenTarget := map[string]bool{}, map[string]bool{}
	for _, domain := range manifest.Domains {
		if domain.Name == "" || seenName[domain.Name] || domain.Size < 0 || domain.Mode&^0777 != 0 || !isNativeLowerHex(domain.SHA256, 64) || !filepath.IsAbs(domain.SourcePath) {
			return fmt.Errorf("%w: invalid native domain record", ErrNativeMigration)
		}
		if domain.Applied > manifest.Source.Applied {
			return fmt.Errorf("%w: native domain %s is ahead of Authority cut", ErrNativeMigration, domain.Name)
		}
		target, err := cleanNativeRelativePath(domain.Target)
		if err != nil || target != domain.Target || seenTarget[target] {
			return fmt.Errorf("%w: invalid native target %q", ErrNativeMigration, domain.Target)
		}
		seenName[domain.Name], seenTarget[target] = true, true
	}
	if want := nativeMigrationID(manifest); manifest.MigrationID != want {
		return fmt.Errorf("%w: migration id does not cover native records", ErrNativeMigration)
	}
	return nil
}

func nativeMigrationID(manifest NativeMigrationManifest) string {
	type identity struct {
		Source  NativeMigrationCut      `json:"source"`
		Domains []NativeMigrationDomain `json:"domains"`
	}
	raw, _ := json.Marshal(identity{Source: manifest.Source, Domains: manifest.Domains})
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:16])
}

func publishNativeManifest(path string, manifest NativeMigrationManifest) error {
	if err := validateNativeManifest(manifest); err != nil {
		return err
	}
	raw, err := json.Marshal(manifest)
	if err != nil {
		return err
	}
	if info, statErr := os.Lstat(path); statErr == nil {
		if !info.Mode().IsRegular() || info.Mode()&os.ModeSymlink != 0 {
			return fmt.Errorf("%w: manifest is not a regular file", ErrNativeMigration)
		}
		got, err := readNativeMigrationManifest(path)
		if err != nil || got.MigrationID != manifest.MigrationID {
			return fmt.Errorf("%w: manifest already exists with another identity", ErrNativeMigration)
		}
		return nil
	} else if !errors.Is(statErr, os.ErrNotExist) {
		return statErr
	}
	if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(filepath.Dir(path), ".native-migration-manifest-*")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	defer os.Remove(tmpName)
	if err := tmp.Chmod(0600); err != nil {
		_ = tmp.Close()
		return err
	}
	_, writeErr := tmp.Write(raw)
	syncErr := tmp.Sync()
	closeErr := tmp.Close()
	if err := errors.Join(writeErr, syncErr, closeErr); err != nil {
		return err
	}
	if err := os.Link(tmpName, path); err != nil {
		return fmt.Errorf("%w: publish manifest: %v", ErrNativeMigration, err)
	}
	return utils.SyncDir(filepath.Dir(path))
}

func readNativeMigrationManifest(path string) (NativeMigrationManifest, error) {
	var manifest NativeMigrationManifest
	raw, err := readMigrationBoundedFile(path, nativeMigrationMaxBytes)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return manifest, err
		}
		return manifest, fmt.Errorf("%w: invalid native manifest file: %v", ErrNativeMigration, err)
	}
	if err := rejectDuplicateNativeJSONKeys(raw); err != nil {
		return manifest, fmt.Errorf("%w: %v", ErrNativeMigration, err)
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&manifest); err != nil {
		return manifest, fmt.Errorf("%w: decode native manifest: %v", ErrNativeMigration, err)
	}
	var extra any
	if err := decoder.Decode(&extra); err != io.EOF {
		return manifest, fmt.Errorf("%w: trailing native manifest data", ErrNativeMigration)
	}
	canonical, err := json.Marshal(manifest)
	if err != nil || !bytes.Equal(raw, canonical) {
		return manifest, fmt.Errorf("%w: native manifest is not canonical JSON", ErrNativeMigration)
	}
	if err := validateNativeManifest(manifest); err != nil {
		return manifest, err
	}
	return manifest, nil
}

func rejectDuplicateNativeJSONKeys(raw []byte) error {
	decoder := json.NewDecoder(bytes.NewReader(raw))
	var walk func(json.Token) error
	walk = func(token json.Token) error {
		delim, ok := token.(json.Delim)
		if !ok {
			return nil
		}
		switch delim {
		case '{':
			seen := map[string]bool{}
			for decoder.More() {
				key, err := decoder.Token()
				if err != nil {
					return err
				}
				name, ok := key.(string)
				if !ok || seen[name] {
					return fmt.Errorf("duplicate or invalid JSON object key")
				}
				seen[name] = true
				value, err := decoder.Token()
				if err != nil {
					return err
				}
				if err := walk(value); err != nil {
					return err
				}
			}
			_, err := decoder.Token()
			return err
		case '[':
			for decoder.More() {
				value, err := decoder.Token()
				if err != nil {
					return err
				}
				if err := walk(value); err != nil {
					return err
				}
			}
			_, err := decoder.Token()
			return err
		default:
			return nil
		}
	}
	first, err := decoder.Token()
	if err != nil {
		return err
	}
	if err := walk(first); err != nil {
		return err
	}
	if _, err := decoder.Token(); err != io.EOF {
		if err == nil {
			return errors.New("trailing JSON value")
		}
		return err
	}
	return nil
}

func replaceNativeManifest(path string, manifest NativeMigrationManifest) error {
	if err := validateNativeManifest(manifest); err != nil {
		return err
	}
	raw, err := json.Marshal(manifest)
	if err != nil {
		return err
	}
	tmp, err := os.CreateTemp(filepath.Dir(path), ".native-migration-manifest-*")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	defer os.Remove(tmpName)
	if err := tmp.Chmod(0600); err != nil {
		_ = tmp.Close()
		return err
	}
	_, writeErr := tmp.Write(raw)
	syncErr := tmp.Sync()
	closeErr := tmp.Close()
	if err := errors.Join(writeErr, syncErr, closeErr); err != nil {
		return err
	}
	if err := os.Rename(tmpName, path); err != nil {
		return fmt.Errorf("%w: replace native manifest: %v", ErrNativeMigration, err)
	}
	return utils.SyncDir(filepath.Dir(path))
}

func cleanNativeRelativePath(path string) (string, error) {
	if path == "" || filepath.IsAbs(path) {
		return "", fmt.Errorf("%w: absolute or empty target", ErrNativeMigration)
	}
	clean := filepath.Clean(path)
	if clean == "." || clean == ".." || strings.HasPrefix(clean, ".."+string(filepath.Separator)) {
		return "", fmt.Errorf("%w: target escapes destination", ErrNativeMigration)
	}
	return clean, nil
}

func safeNativeJoin(root, relative string) (string, error) {
	clean, err := cleanNativeRelativePath(relative)
	if err != nil {
		return "", err
	}
	current := root
	parts := strings.Split(clean, string(filepath.Separator))
	for i, part := range parts {
		current = filepath.Join(current, part)
		info, statErr := os.Lstat(current)
		if errors.Is(statErr, os.ErrNotExist) {
			if i != len(parts)-1 {
				return "", fmt.Errorf("%w: missing destination parent %s", ErrNativeMigration, current)
			}
			break
		}
		if statErr != nil {
			return "", statErr
		}
		if info.Mode()&os.ModeSymlink != 0 {
			return "", fmt.Errorf("%w: destination parent is a symlink", ErrNativeMigration)
		}
		if i != len(parts)-1 && !info.IsDir() {
			return "", fmt.Errorf("%w: destination parent is not a directory", ErrNativeMigration)
		}
	}
	return filepath.Join(root, clean), nil
}

func validateNativeMigrationPaths(manifest NativeMigrationManifest, destination string) error {
	destination = filepath.Clean(destination)
	if err := rejectNativeMigrationPathSymlinks(destination); err != nil {
		return fmt.Errorf("%w: destination path: %v", ErrNativeMigration, err)
	}
	for _, domain := range manifest.Domains {
		source := filepath.Clean(domain.SourcePath)
		if err := rejectNativeMigrationPathSymlinks(source); err != nil {
			return fmt.Errorf("%w: source path: %v", ErrNativeMigration, err)
		}
		if nativeMigrationPathsOverlap(source, destination) {
			return fmt.Errorf("%w: source %s overlaps destination %s", ErrNativeMigration, source, destination)
		}
	}
	return nil
}

func validateNativeMigrationPathPair(leftLabel, left, rightLabel, right string) error {
	left, right = filepath.Clean(left), filepath.Clean(right)
	if err := rejectNativeMigrationPathSymlinks(left); err != nil {
		return fmt.Errorf("%w: %s path: %v", ErrNativeMigration, leftLabel, err)
	}
	if err := rejectNativeMigrationPathSymlinks(right); err != nil {
		return fmt.Errorf("%w: %s path: %v", ErrNativeMigration, rightLabel, err)
	}
	if nativeMigrationPathsOverlap(left, right) {
		return fmt.Errorf("%w: %s %s overlaps %s %s", ErrNativeMigration, leftLabel, left, rightLabel, right)
	}
	return nil
}

func nativeMigrationPathsOverlap(left, right string) bool {
	return left == right || isPathWithin(left, right) || isPathWithin(right, left)
}

func rejectNativeMigrationPathSymlinks(path string) error {
	absolute, err := filepath.Abs(path)
	if err != nil {
		return fmt.Errorf("resolve path %s: %v", path, err)
	}
	path = filepath.Clean(absolute)
	for {
		info, err := os.Lstat(path)
		if err == nil {
			if info.Mode()&os.ModeSymlink != 0 {
				return fmt.Errorf("path component %s is a symlink", path)
			}
		} else if !errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("inspect path component %s: %v", path, err)
		}
		parent := filepath.Dir(path)
		if parent == path {
			return nil
		}
		path = parent
	}
}

func isPathWithin(path, root string) bool {
	rel, err := filepath.Rel(root, path)
	return err == nil && rel != "." && rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator))
}

func isNativeLowerHex(value string, length int) bool {
	if len(value) != length {
		return false
	}
	for _, r := range value {
		if (r < '0' || r > '9') && (r < 'a' || r > 'f') {
			return false
		}
	}
	return true
}
