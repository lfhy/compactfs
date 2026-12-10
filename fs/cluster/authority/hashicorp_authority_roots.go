package authority

// This file contains the offline staging boundary for HashiCorp first-start
// Authority roots. A fresh root deliberately contains only the canonical
// migration and target manifests; its authority.db is created by Authority
// when the target process opens it and its HashiCorp raft state is supplied by
// PrepareHashiCorpAuthoritySeed. Copying one source authority.db into several
// roots would bind every process to the source NodeID/PeerNodeID and is
// rejected by Authority.Open.

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"

	"github.com/lfhy/compactfs/utils"
)

// PrepareHashiCorpAuthorityRootSet publishes one fresh first-start root per
// target member. The source is locked and reread before any destination is
// touched. Existing complete roots and deterministic, validated staging roots
// left by an interrupted publication are accepted as resumable evidence; an
// ambiguous destination/staging pair, malformed staging root or changed source
// fails closed. Publication remains per-directory and therefore does not claim
// a cross-directory transaction.
//
// The roots contain no authority.db, authority-engine.json, or HashiCorp WAL.
// The target process creates its local empty Authority state and restores the
// CPFSAIM1 application image from the separately prepared HashiCorp seed.
func PrepareHashiCorpAuthorityRootSet(sourceDirectory string, target HashiCorpTargetManifest, destinations map[string]string, quarantineDirectory string) error {
	sourceDirectory, err := filepath.Abs(sourceDirectory)
	if err != nil {
		return fmt.Errorf("%w: source Authority directory: %v", ErrMigrationMismatch, err)
	}
	if err := rejectAuthorityMigrationPathSymlinks(sourceDirectory); err != nil {
		return fmt.Errorf("%w: source Authority directory: %v", ErrMigrationMismatch, err)
	}
	if err := ValidateHashiCorpTargetManifest(target); err != nil {
		return err
	}
	destinations, quarantineDirectory, err = validateHashiCorpAuthorityRootSetPaths(sourceDirectory, target, destinations, quarantineDirectory)
	if err != nil {
		return err
	}
	release, err := lockAuthorityEngineDirectory(sourceDirectory)
	if err != nil {
		return err
	}
	defer release()
	authorityManifest, exists, err := readAuthorityMigration(sourceDirectory)
	if err != nil {
		return err
	}
	if !exists {
		return fmt.Errorf("%w: source has no published migration manifest", ErrMigrationRequired)
	}
	if err := ValidateHashiCorpTargetManifestForAuthority(target, authorityManifest); err != nil {
		return err
	}
	identity, exists, err := readEngineIdentity(sourceDirectory)
	if err != nil {
		return err
	}
	if !exists {
		return fmt.Errorf("%w: source engine marker is missing", ErrMigrationMismatch)
	}
	sourceEngine, err := identity.consensusEngine()
	if err != nil {
		return err
	}
	if sourceEngine != authorityManifest.sourceEngine() {
		return fmt.Errorf("%w: source marker differs from migration manifest", ErrMigrationMismatch)
	}
	if err := inspectAuthorityDatabaseFile(sourceDirectory); err != nil {
		return err
	}
	status, err := readAuthorityStatus(filepath.Join(sourceDirectory, authorityDatabaseFileName))
	if err != nil {
		return err
	}
	if err := validateStableMigrationStatus(status); err != nil {
		return err
	}
	if !engineIndicatedByStatus(status, sourceEngine) || migrationCutFromStatus(status, sourceEngine) != authorityManifest.Source {
		return fmt.Errorf("%w: source database cut differs from migration manifest", ErrMigrationMismatch)
	}

	type stagedRoot struct {
		node, stage, destination string
		ready                    bool
	}
	memberIDs := targetMemberIDs(target)
	pending := make([]stagedRoot, 0, len(memberIDs))
	published := 0
	for _, nodeID := range memberIDs {
		destination := destinations[nodeID]
		stage := hashicorpAuthorityRootStagePath(destination, authorityManifest.MigrationID, nodeID)
		destinationInfo, destinationErr := os.Lstat(destination)
		stageInfo, stageErr := os.Lstat(stage)
		if destinationErr != nil && !errors.Is(destinationErr, os.ErrNotExist) {
			return fmt.Errorf("%w: inspect Authority root for %q: %v", ErrMigrationMismatch, nodeID, destinationErr)
		}
		if stageErr != nil && !errors.Is(stageErr, os.ErrNotExist) {
			return fmt.Errorf("%w: inspect staged Authority root for %q: %v", ErrMigrationMismatch, nodeID, stageErr)
		}
		destinationExists := destinationErr == nil
		stageExists := stageErr == nil
		if destinationExists && stageExists {
			return fmt.Errorf("%w: Authority root %q has both destination and staged evidence", ErrMigrationMismatch, nodeID)
		}
		if destinationExists {
			if !destinationInfo.IsDir() || destinationInfo.Mode()&os.ModeSymlink != 0 {
				return fmt.Errorf("%w: Authority root for %q is not a regular directory", ErrMigrationMismatch, nodeID)
			}
			if err := validateHashiCorpAuthorityRoot(destination, authorityManifest, target); err != nil {
				return fmt.Errorf("%w: existing Authority root %q: %v", ErrMigrationMismatch, nodeID, err)
			}
			published++
			continue
		}
		if stageExists {
			if !stageInfo.IsDir() || stageInfo.Mode()&os.ModeSymlink != 0 {
				return fmt.Errorf("%w: staged Authority root for %q is not a regular directory", ErrMigrationMismatch, nodeID)
			}
			if err := validateHashiCorpAuthorityRoot(stage, authorityManifest, target); err != nil {
				return fmt.Errorf("%w: staged Authority root %q: %v", ErrMigrationMismatch, nodeID, err)
			}
		}
		pending = append(pending, stagedRoot{node: nodeID, stage: stage, destination: destination, ready: stageExists})
	}
	if published == len(memberIDs) {
		return nil
	}

	// Only artifacts created by this call are quarantined on failure. A valid
	// destination or staging root adopted from an interrupted earlier call is
	// retained so an operator can retry with the same operation identity.
	created := make([]stagedRoot, 0, len(pending))
	quarantinePublished := func() error {
		if len(created) == 0 {
			return nil
		}
		if err := utils.MkdirAll(quarantineDirectory, 0700); err != nil {
			return err
		}
		var joined error
		for _, item := range created {
			for _, path := range []string{item.stage, item.destination} {
				info, statErr := os.Lstat(path)
				if errors.Is(statErr, os.ErrNotExist) {
					continue
				}
				if statErr != nil {
					joined = errors.Join(joined, statErr)
					continue
				}
				if !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
					joined = errors.Join(joined, fmt.Errorf("%w: partial Authority root %q is not a regular directory", ErrMigrationMismatch, item.node))
					continue
				}
				quarantined := filepath.Join(quarantineDirectory, hashicorpStateNodeSuffix(item.node))
				if _, targetErr := os.Lstat(quarantined); targetErr == nil {
					joined = errors.Join(joined, fmt.Errorf("%w: Authority root quarantine already contains %q", ErrMigrationMismatch, item.node))
					continue
				} else if !errors.Is(targetErr, os.ErrNotExist) {
					joined = errors.Join(joined, targetErr)
					continue
				}
				if renameErr := os.Rename(path, quarantined); renameErr != nil {
					joined = errors.Join(joined, renameErr)
				} else if syncErr := utils.SyncDir(filepath.Dir(path)); syncErr != nil {
					joined = errors.Join(joined, syncErr)
				}
				break
			}
		}
		joined = errors.Join(joined, utils.SyncDir(quarantineDirectory))
		return joined
	}
	fail := func(cause error) error { return errors.Join(cause, quarantinePublished()) }
	for _, item := range pending {
		if err := utils.MkdirAll(filepath.Dir(item.destination), 0700); err != nil {
			return fail(err)
		}
		if !item.ready {
			if err := os.Mkdir(item.stage, 0700); err != nil {
				return fail(fmt.Errorf("%w: create Authority root staging directory for %q: %v", ErrMigrationMismatch, item.node, err))
			}
			created = append(created, item)
			if err := publishAuthorityMigration(item.stage, authorityManifest, nil); err != nil {
				return fail(err)
			}
			if err := PublishHashiCorpTargetManifest(HashiCorpTargetManifestPath(item.stage), target); err != nil {
				return fail(err)
			}
			if err := utils.SyncDir(item.stage); err != nil {
				return fail(err)
			}
		}
		if err := validateHashiCorpAuthorityRoot(item.stage, authorityManifest, target); err != nil {
			return fail(fmt.Errorf("%w: staged Authority root %q: %v", ErrMigrationMismatch, item.node, err))
		}
	}
	for _, item := range pending {
		if err := publishHashiCorpDirectoryNoReplace(item.stage, item.destination); err != nil {
			return fail(fmt.Errorf("%w: publish Authority root %q: %v", ErrMigrationMismatch, item.node, err))
		}
		if err := utils.SyncDir(filepath.Dir(item.destination)); err != nil {
			return fail(fmt.Errorf("%w: sync Authority root parent %q: %v", ErrMigrationMismatch, item.node, err))
		}
	}
	return nil
}

func hashicorpAuthorityRootStagePath(destination, migrationID, nodeID string) string {
	return destination + ".compactfs-authority-root-" + migrationID + "-" + hashicorpStateNodeSuffix(nodeID)
}

// RollbackHashiCorpAuthorityRootSet validates and quarantines every present
// fresh root. Missing roots are accepted so a retry after a partial quarantine
// can finish. Seed state and first-start sidecars remain inside the quarantined
// directory; no bytes are deleted.
func RollbackHashiCorpAuthorityRootSet(target HashiCorpTargetManifest, authorityManifest AuthorityMigrationManifest, destinations map[string]string, quarantineDirectory string) error {
	if err := ValidateHashiCorpTargetManifestForAuthority(target, authorityManifest); err != nil {
		return err
	}
	destinations, quarantineDirectory, err := validateHashiCorpAuthorityRootSetPaths("", target, destinations, quarantineDirectory)
	if err != nil {
		return err
	}
	if err := rejectAuthorityMigrationPathSymlinks(quarantineDirectory); err != nil {
		return fmt.Errorf("%w: quarantine path: %v", ErrMigrationMismatch, err)
	}
	for _, nodeID := range targetMemberIDs(target) {
		path := destinations[nodeID]
		info, statErr := os.Lstat(path)
		if errors.Is(statErr, os.ErrNotExist) {
			continue
		}
		if statErr != nil {
			return fmt.Errorf("%w: inspect Authority root %q: %v", ErrMigrationMismatch, nodeID, statErr)
		}
		if !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
			return fmt.Errorf("%w: Authority root %q is not a regular directory", ErrMigrationMismatch, nodeID)
		}
		if err := validateHashiCorpAuthorityRoot(path, authorityManifest, target); err != nil {
			return fmt.Errorf("%w: Authority root %q: %v", ErrMigrationMismatch, nodeID, err)
		}
	}
	if err := utils.MkdirAll(quarantineDirectory, 0700); err != nil {
		return err
	}
	for _, nodeID := range targetMemberIDs(target) {
		path := destinations[nodeID]
		if _, statErr := os.Lstat(path); errors.Is(statErr, os.ErrNotExist) {
			continue
		}
		quarantined := filepath.Join(quarantineDirectory, hashicorpStateNodeSuffix(nodeID))
		if _, statErr := os.Lstat(quarantined); statErr == nil {
			return fmt.Errorf("%w: Authority root quarantine already contains %q", ErrMigrationMismatch, nodeID)
		} else if !errors.Is(statErr, os.ErrNotExist) {
			return statErr
		}
		if err := os.Rename(path, quarantined); err != nil {
			return fmt.Errorf("%w: quarantine Authority root %q: %v", ErrMigrationMismatch, nodeID, err)
		}
		if err := utils.SyncDir(filepath.Dir(path)); err != nil {
			return err
		}
	}
	return utils.SyncDir(quarantineDirectory)
}

// ValidateHashiCorpAuthorityRootSet verifies an already staged fresh root set
// without creating or moving anything. Every member must be present and each
// root must contain only the canonical migration and target evidence accepted
// by Authority's first-start path.
func ValidateHashiCorpAuthorityRootSet(target HashiCorpTargetManifest, authorityManifest AuthorityMigrationManifest, destinations map[string]string) error {
	if err := ValidateHashiCorpTargetManifestForAuthority(target, authorityManifest); err != nil {
		return err
	}
	resolved, err := validateHashiCorpAuthorityRootSetDestinations(target, destinations)
	if err != nil {
		return err
	}
	for _, nodeID := range targetMemberIDs(target) {
		path := resolved[nodeID]
		info, statErr := os.Lstat(path)
		if errors.Is(statErr, os.ErrNotExist) {
			return fmt.Errorf("%w: Authority root for %q is missing", ErrMigrationMismatch, nodeID)
		}
		if statErr != nil {
			return fmt.Errorf("%w: inspect Authority root for %q: %v", ErrMigrationMismatch, nodeID, statErr)
		}
		if !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
			return fmt.Errorf("%w: Authority root for %q is not a regular directory", ErrMigrationMismatch, nodeID)
		}
		if err := validateHashiCorpAuthorityRoot(path, authorityManifest, target); err != nil {
			return fmt.Errorf("%w: Authority root %q: %v", ErrMigrationMismatch, nodeID, err)
		}
	}
	return nil
}

// ValidateHashiCorpAuthorityRuntimeRootSet verifies the roots after Authority
// has opened them. It deliberately does not open authority.db: the database
// is only required to be a non-empty regular file here, while the HashiCorp
// member identity and completed bootstrap marker are checked without hashing
// its mutable Raft store or snapshot tree. The caller must provide the target
// state map so a state directory redirected
// outside root/hashicorp cannot be accepted accidentally.
func ValidateHashiCorpAuthorityRuntimeRootSet(target HashiCorpTargetManifest, authorityManifest AuthorityMigrationManifest, destinations, targetStateDirectories map[string]string) error {
	if err := ValidateHashiCorpTargetManifestForAuthority(target, authorityManifest); err != nil {
		return err
	}
	resolvedDestinations, err := validateHashiCorpAuthorityRootSetDestinations(target, destinations)
	if err != nil {
		return err
	}
	resolvedStateDirectories, err := normalizeHashiCorpStateDirectories(target, targetStateDirectories, true)
	if err != nil {
		return err
	}
	for _, member := range target.Members {
		nodeID := member.NodeID
		static := hashiCorpTargetMemberIsStatic(target, nodeID)
		root := resolvedDestinations[nodeID]
		stateDirectory := resolvedStateDirectories[nodeID]
		expectedStateDirectory := filepath.Join(root, hashicorpStateDirName)
		if stateDirectory != expectedStateDirectory {
			return fmt.Errorf("%w: HashiCorp state for %q must be exactly %s", ErrMigrationMismatch, nodeID, expectedStateDirectory)
		}
		rootInfo, statErr := os.Lstat(root)
		if statErr != nil || !rootInfo.IsDir() || rootInfo.Mode()&os.ModeSymlink != 0 {
			return fmt.Errorf("%w: opened Authority root for %q is not a regular directory: %v", ErrMigrationMismatch, nodeID, statErr)
		}
		if static {
			manifest, manifestErr := LoadAuthorityMigrationManifest(root)
			if manifestErr != nil {
				return fmt.Errorf("%w: load opened Authority migration for %q: %v", ErrMigrationMismatch, nodeID, manifestErr)
			}
			if !sameMigrationIdentity(manifest, authorityManifest) {
				return fmt.Errorf("%w: opened Authority migration for %q differs", ErrMigrationMismatch, nodeID)
			}
			gotTarget, targetErr := LoadHashiCorpTargetManifest(HashiCorpTargetManifestPath(root))
			if targetErr != nil {
				return fmt.Errorf("%w: load opened HashiCorp target for %q: %v", ErrMigrationMismatch, nodeID, targetErr)
			}
			if target.FormatVersion == hashicorpRollbackTargetManifestVersion {
				// A plan-added member has no migrated target file. A static
				// member must retain exactly the immutable source target; the
				// derived rollback target never rewrites or replaces it.
				staticTarget := HashiCorpTargetManifest{
					Format: hashicorpTargetManifestFormat, FormatVersion: hashicorpTargetManifestVersion,
					MigrationID: target.MigrationID, ClusterID: target.ClusterID, GroupID: target.GroupID,
					Generation: target.Generation, Epoch: target.Epoch,
					Members: append([]HashiCorpTargetMember(nil), target.StaticMembers...),
				}
				staticDigest, digestErr := hashicorpTargetDigestV1(staticTarget)
				if digestErr != nil || staticDigest != target.SourceTargetDigest {
					return fmt.Errorf("%w: derived rollback target has an invalid static member set", ErrMigrationMismatch)
				}
				staticTarget.TargetDigest = staticDigest
				staticTarget.CreatedAt = gotTarget.CreatedAt
				if gotTarget.FormatVersion != hashicorpTargetManifestVersion || gotTarget.MigrationID != target.MigrationID ||
					gotTarget.TargetDigest != target.SourceTargetDigest || gotTarget.ClusterID != target.ClusterID || gotTarget.GroupID != target.GroupID ||
					gotTarget.Generation != target.Generation || gotTarget.Epoch != target.Epoch || !equalHashiCorpTargetMembers(gotTarget.Members, target.StaticMembers) {
					return fmt.Errorf("%w: opened HashiCorp target for %q differs from the immutable source target", ErrMigrationMismatch, nodeID)
				}
			} else {
				gotDigest, gotDigestErr := hashicorpTargetDigest(gotTarget)
				wantDigest, wantDigestErr := hashicorpTargetDigest(target)
				if gotDigestErr != nil || wantDigestErr != nil || gotTarget.MigrationID != target.MigrationID || gotTarget.TargetDigest != target.TargetDigest || gotDigest != wantDigest {
					return fmt.Errorf("%w: opened HashiCorp target for %q differs", ErrMigrationMismatch, nodeID)
				}
			}
		} else {
			// A plan-added voter joined an existing group from an empty root.
			// Its root must not claim a migrated Authority or a static target;
			// the effective rollback identity is bound through the plan digest
			// in the derived target and the durable raft snapshot.
			if _, err := os.Lstat(filepath.Join(root, authorityMigrationFile)); !errors.Is(err, os.ErrNotExist) {
				return fmt.Errorf("%w: plan-added Authority root %q unexpectedly has a migration manifest: %v", ErrMigrationMismatch, nodeID, err)
			}
			if _, err := os.Lstat(HashiCorpTargetManifestPath(root)); !errors.Is(err, os.ErrNotExist) {
				return fmt.Errorf("%w: plan-added Authority root %q unexpectedly has a target manifest: %v", ErrMigrationMismatch, nodeID, err)
			}
			for _, marker := range []string{filepath.Join(root, hashicorpBootstrapFile), filepath.Join(stateDirectory, hashicorpBootstrapFile)} {
				if _, err := os.Lstat(marker); !errors.Is(err, os.ErrNotExist) {
					return fmt.Errorf("%w: plan-added Authority root %q unexpectedly has a bootstrap marker %s: %v", ErrMigrationMismatch, nodeID, marker, err)
				}
			}
		}
		identity, exists, identityErr := readEngineIdentity(root)
		if identityErr != nil {
			return fmt.Errorf("%w: read opened Authority engine marker for %q: %v", ErrMigrationMismatch, nodeID, identityErr)
		}
		if !exists {
			return fmt.Errorf("%w: opened Authority engine marker for %q is missing", ErrMigrationMismatch, nodeID)
		}
		engine, engineErr := identity.consensusEngine()
		if engineErr != nil {
			return fmt.Errorf("%w: opened Authority engine marker for %q: %v", ErrMigrationMismatch, nodeID, engineErr)
		}
		if engine != hashicorpConsensusEngine {
			return fmt.Errorf("%w: opened Authority root for %q has engine %s/v%d", ErrMigrationMismatch, nodeID, engine.ID, engine.Version)
		}
		databaseInfo, databaseErr := os.Lstat(filepath.Join(root, authorityDatabaseFileName))
		if databaseErr != nil || !databaseInfo.Mode().IsRegular() || databaseInfo.Mode()&os.ModeSymlink != 0 || databaseInfo.Size() == 0 {
			return fmt.Errorf("%w: opened Authority database for %q is missing, empty, or non-regular: %v", ErrMigrationMismatch, nodeID, databaseErr)
		}
		if err := validateHashiCorpTargetStateMemberIdentity(target, member, stateDirectory, false); err != nil {
			return fmt.Errorf("%w: inspect opened HashiCorp member %q: %v", ErrMigrationMismatch, nodeID, err)
		}
	}
	return nil
}

func equalHashiCorpTargetMembers(left, right []HashiCorpTargetMember) bool {
	if len(left) != len(right) {
		return false
	}
	for index := range left {
		if left[index] != right[index] {
			return false
		}
	}
	return true
}

// RollbackHashiCorpAuthorityRootSetToQuarantines moves a fresh root set to
// explicit per-member quarantine paths. The source path is checked for overlap
// before any rename. Each member must exist in exactly one
// side of the destination/quarantine boundary, so an interrupted rename can
// be resumed without treating missing evidence as success. All roots are
// validated before the first rename; the operation is per-directory and does
// not claim a cross-directory transaction.
func RollbackHashiCorpAuthorityRootSetToQuarantines(sourceDirectory string, target HashiCorpTargetManifest, authorityManifest AuthorityMigrationManifest, destinations, quarantines map[string]string) error {
	roots, err := resolveHashiCorpAuthorityRollbackRoots(sourceDirectory, target, authorityManifest, destinations, quarantines)
	if err != nil {
		return err
	}
	for _, root := range roots {
		if err := validateHashiCorpAuthorityRoot(root.selected, authorityManifest, target); err != nil {
			return fmt.Errorf("%w: Authority root %q: %v", ErrMigrationMismatch, root.node, err)
		}
	}
	return quarantineHashiCorpAuthorityRoots(roots, os.Rename)
}

func validateHashiCorpAuthorityRootSetPaths(sourceDirectory string, target HashiCorpTargetManifest, destinations map[string]string, quarantineDirectory string) (map[string]string, string, error) {
	if len(destinations) != len(target.Members) {
		return nil, "", fmt.Errorf("%w: Authority root map has %d entries, target has %d members", ErrMigrationMismatch, len(destinations), len(target.Members))
	}
	if strings.TrimSpace(quarantineDirectory) == "" {
		return nil, "", fmt.Errorf("%w: Authority root quarantine directory is required", ErrMigrationMismatch)
	}
	quarantineDirectory, err := filepath.Abs(quarantineDirectory)
	if err != nil {
		return nil, "", fmt.Errorf("%w: quarantine directory: %v", ErrMigrationMismatch, err)
	}
	if err := rejectAuthorityMigrationPathSymlinks(quarantineDirectory); err != nil {
		return nil, "", fmt.Errorf("%w: quarantine directory: %v", ErrMigrationMismatch, err)
	}
	result, err := validateHashiCorpAuthorityRootSetDestinations(target, destinations)
	if err != nil {
		return nil, "", err
	}
	for _, member := range target.Members {
		directory := result[member.NodeID]
		if pathsOverlapEither(directory, quarantineDirectory) || (sourceDirectory != "" && pathsOverlapEither(directory, sourceDirectory)) {
			return nil, "", fmt.Errorf("%w: Authority root %q overlaps source or quarantine", ErrMigrationMismatch, member.NodeID)
		}
	}
	return result, quarantineDirectory, nil
}

func validateHashiCorpAuthorityRootSetDestinations(target HashiCorpTargetManifest, destinations map[string]string) (map[string]string, error) {
	if len(destinations) != len(target.Members) {
		return nil, fmt.Errorf("%w: Authority root map has %d entries, target has %d members", ErrMigrationMismatch, len(destinations), len(target.Members))
	}
	result := make(map[string]string, len(destinations))
	seen := make(map[string]string, len(destinations))
	for _, member := range target.Members {
		directory, ok := destinations[member.NodeID]
		if !ok || strings.TrimSpace(directory) == "" {
			return nil, fmt.Errorf("%w: Authority root is missing member %q", ErrMigrationMismatch, member.NodeID)
		}
		var err error
		directory, err = filepath.Abs(directory)
		if err != nil {
			return nil, fmt.Errorf("%w: Authority root %q: %v", ErrMigrationMismatch, member.NodeID, err)
		}
		if err := rejectAuthorityMigrationPathSymlinks(directory); err != nil {
			return nil, fmt.Errorf("%w: Authority root %q: %v", ErrMigrationMismatch, member.NodeID, err)
		}
		if previous, ok := seen[directory]; ok {
			return nil, fmt.Errorf("%w: Authority roots %q and %q alias %s", ErrMigrationMismatch, previous, member.NodeID, directory)
		}
		seen[directory] = member.NodeID
		result[member.NodeID] = directory
	}
	for nodeID := range destinations {
		if _, ok := result[nodeID]; !ok {
			return nil, fmt.Errorf("%w: Authority root map has unknown member %q", ErrMigrationMismatch, nodeID)
		}
	}
	ids := targetMemberIDs(target)
	for i, left := range ids {
		for _, right := range ids[i+1:] {
			if pathsOverlapEither(result[left], result[right]) {
				return nil, fmt.Errorf("%w: Authority roots %q and %q overlap", ErrMigrationMismatch, left, right)
			}
		}
	}
	return result, nil
}

func validateHashiCorpAuthorityRootQuarantinePaths(target HashiCorpTargetManifest, destinations, quarantines map[string]string) (map[string]string, map[string]string, error) {
	resolvedDestinations, err := validateHashiCorpAuthorityRootSetDestinations(target, destinations)
	if err != nil {
		return nil, nil, err
	}
	if len(quarantines) != len(target.Members) {
		return nil, nil, fmt.Errorf("%w: Authority quarantine map has %d entries, target has %d members", ErrMigrationMismatch, len(quarantines), len(target.Members))
	}
	resolvedQuarantines := make(map[string]string, len(quarantines))
	seen := make(map[string]string, len(quarantines))
	for _, member := range target.Members {
		path, ok := quarantines[member.NodeID]
		if !ok || strings.TrimSpace(path) == "" {
			return nil, nil, fmt.Errorf("%w: Authority quarantine is missing member %q", ErrMigrationMismatch, member.NodeID)
		}
		path, err = filepath.Abs(path)
		if err != nil {
			return nil, nil, fmt.Errorf("%w: Authority quarantine %q: %v", ErrMigrationMismatch, member.NodeID, err)
		}
		if err := rejectAuthorityMigrationPathSymlinks(path); err != nil {
			return nil, nil, fmt.Errorf("%w: Authority quarantine %q: %v", ErrMigrationMismatch, member.NodeID, err)
		}
		if previous, exists := seen[path]; exists {
			return nil, nil, fmt.Errorf("%w: Authority quarantines %q and %q alias %s", ErrMigrationMismatch, previous, member.NodeID, path)
		}
		seen[path] = member.NodeID
		if pathsOverlapEither(path, resolvedDestinations[member.NodeID]) {
			return nil, nil, fmt.Errorf("%w: Authority quarantine for %q overlaps destination", ErrMigrationMismatch, member.NodeID)
		}
		resolvedQuarantines[member.NodeID] = path
	}
	for nodeID := range quarantines {
		if _, ok := resolvedQuarantines[nodeID]; !ok {
			return nil, nil, fmt.Errorf("%w: Authority quarantine map has unknown member %q", ErrMigrationMismatch, nodeID)
		}
	}
	for quarantineNode, quarantinePath := range resolvedQuarantines {
		for destinationNode, destinationPath := range resolvedDestinations {
			if pathsOverlapEither(quarantinePath, destinationPath) {
				return nil, nil, fmt.Errorf("%w: Authority quarantine %q overlaps destination %q", ErrMigrationMismatch, quarantineNode, destinationNode)
			}
		}
	}
	ids := targetMemberIDs(target)
	for i, left := range ids {
		for _, right := range ids[i+1:] {
			if pathsOverlapEither(resolvedQuarantines[left], resolvedQuarantines[right]) {
				return nil, nil, fmt.Errorf("%w: Authority quarantines %q and %q overlap", ErrMigrationMismatch, left, right)
			}
		}
	}
	return resolvedDestinations, resolvedQuarantines, nil
}

func targetMemberIDs(target HashiCorpTargetManifest) []string {
	ids := make([]string, 0, len(target.Members))
	for _, member := range target.Members {
		ids = append(ids, member.NodeID)
	}
	sort.Strings(ids)
	return ids
}

func validateHashiCorpAuthorityRoot(directory string, authorityManifest AuthorityMigrationManifest, target HashiCorpTargetManifest) error {
	manifest, err := LoadAuthorityMigrationManifest(directory)
	if err != nil {
		return err
	}
	if !sameMigrationIdentity(manifest, authorityManifest) {
		return fmt.Errorf("%w: Authority migration manifest differs", ErrMigrationMismatch)
	}
	gotTarget, err := LoadHashiCorpTargetManifest(HashiCorpTargetManifestPath(directory))
	if err != nil {
		return err
	}
	gotDigest, digestErr := hashicorpTargetDigest(gotTarget)
	wantDigest, wantErr := hashicorpTargetDigest(target)
	if digestErr != nil || wantErr != nil || gotTarget.MigrationID != target.MigrationID || gotTarget.TargetDigest != target.TargetDigest || gotDigest != wantDigest {
		return fmt.Errorf("%w: HashiCorp target manifest differs", ErrMigrationMismatch)
	}
	for _, name := range []string{authorityDatabaseFileName, authorityEngineFile} {
		if _, statErr := os.Lstat(filepath.Join(directory, name)); statErr == nil {
			return fmt.Errorf("%w: fresh Authority root contains %s", ErrMigrationMismatch, name)
		} else if !errors.Is(statErr, os.ErrNotExist) {
			return statErr
		}
	}
	return nil
}
