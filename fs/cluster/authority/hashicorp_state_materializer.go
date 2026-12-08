package authority

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/lfhy/compactfs/utils"
)

const maxHashiCorpStateMaterializeWorkers = 4

// MaterializeHashiCorpTargetState copies already materialized per-member
// HashiCorp state into fresh destination directories. It never creates a Raft
// store, rewrites a WAL, or starts a node: callers must supply state that has
// already passed InspectHashiCorpTargetState. Each member is staged and
// published with its own rename; the operation is therefore not a
// cross-directory transaction and callers must use QuarantineHashiCorpTargetState
// after a partial publish.
func MaterializeHashiCorpTargetState(target HashiCorpTargetManifest, sources, destinations map[string]string) (HashiCorpTargetStateInventory, error) {
	var zero HashiCorpTargetStateInventory
	if err := ValidateHashiCorpTargetManifest(target); err != nil {
		return zero, err
	}
	sourceDirs, err := normalizeHashiCorpStateDirectories(target, sources, true)
	if err != nil {
		return zero, err
	}
	destinationDirs, err := normalizeHashiCorpStateDirectories(target, destinations, false)
	if err != nil {
		return zero, err
	}
	if err := rejectHashiCorpStatePathOverlap(sourceDirs, destinationDirs); err != nil {
		return zero, err
	}
	sourceInventory, err := InspectHashiCorpTargetState(target, sourceDirs, nowUTC())
	if err != nil {
		return zero, err
	}
	want := make(map[string]HashiCorpTargetStateRecord, len(sourceInventory.Members))
	for _, record := range sourceInventory.Members {
		want[record.NodeID] = record
	}

	type stagedState struct{ node, stage, destination string }
	type materializePlan struct {
		member      HashiCorpTargetMember
		source      string
		destination string
		stage       string
		existing    bool
	}
	// Member trees are disjoint after normalizeHashiCorpStateDirectories and
	// rejectHashiCorpStatePathOverlap. Preflight all paths in manifest order,
	// then overlap at most four member copy/inspect jobs. Keep one result slot
	// per manifest member so error selection and publication order stay
	// deterministic even when the I/O workers finish out of order.
	plans := make([]materializePlan, len(target.Members))
	stagedByMember := make([]stagedState, len(target.Members))
	memberErrs := make([]error, len(target.Members))
	defer func() {
		for _, item := range stagedByMember {
			if item.stage != "" {
				_ = os.RemoveAll(item.stage)
			}
		}
	}()
	for index, member := range target.Members {
		source := sourceDirs[member.NodeID]
		destination := destinationDirs[member.NodeID]
		plan := materializePlan{member: member, source: source, destination: destination}
		if info, statErr := os.Lstat(destination); statErr == nil {
			if !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
				return zero, fmt.Errorf("%w: destination state for %q is not a regular directory", ErrMigrationMismatch, member.NodeID)
			}
			got, inspectErr := inspectHashiCorpTargetStateMember(target, member, destination)
			if inspectErr != nil || got != want[member.NodeID] {
				return zero, fmt.Errorf("%w: existing destination state for %q differs from source", ErrMigrationMismatch, member.NodeID)
			}
			plan.existing = true
		} else if !errors.Is(statErr, os.ErrNotExist) {
			return zero, fmt.Errorf("%w: inspect destination state for %q: %v", ErrMigrationMismatch, member.NodeID, statErr)
		} else {
			parent := filepath.Dir(destination)
			if err := os.MkdirAll(parent, 0700); err != nil {
				return zero, fmt.Errorf("%w: create destination parent for %q: %v", ErrMigrationMismatch, member.NodeID, err)
			}
			plan.stage = destination + ".compactfs-hashicorp-state-" + target.MigrationID + "-" + hashicorpStateNodeSuffix(member.NodeID)
			if _, stageErr := os.Lstat(plan.stage); stageErr == nil {
				return zero, fmt.Errorf("%w: staging directory already exists for %q", ErrMigrationMismatch, member.NodeID)
			} else if !errors.Is(stageErr, os.ErrNotExist) {
				return zero, fmt.Errorf("%w: inspect staging directory for %q: %v", ErrMigrationMismatch, member.NodeID, stageErr)
			}
			stagedByMember[index] = stagedState{node: member.NodeID, stage: plan.stage, destination: destination}
		}
		plans[index] = plan
	}
	pending := 0
	for _, plan := range plans {
		if !plan.existing {
			pending++
		}
	}
	if pending > 0 {
		jobs := make(chan int)
		workerCount := pending
		if workerCount > maxHashiCorpStateMaterializeWorkers {
			workerCount = maxHashiCorpStateMaterializeWorkers
		}
		var workers sync.WaitGroup
		for worker := 0; worker < workerCount; worker++ {
			workers.Add(1)
			go func() {
				defer workers.Done()
				for index := range jobs {
					plan := plans[index]
					if err := copyHashiCorpStateTree(plan.source, plan.stage); err != nil {
						memberErrs[index] = err
						continue
					}
					got, inspectErr := inspectHashiCorpTargetStateMember(target, plan.member, plan.stage)
					if inspectErr != nil || got != want[plan.member.NodeID] {
						memberErrs[index] = fmt.Errorf("%w: staged destination state for %q differs from source", ErrMigrationMismatch, plan.member.NodeID)
					}
				}
			}()
		}
		for index, plan := range plans {
			if !plan.existing {
				jobs <- index
			}
		}
		close(jobs)
		workers.Wait()
	}
	staged := make([]stagedState, 0, len(target.Members))
	for index, err := range memberErrs {
		if err != nil {
			return zero, err
		}
		if stagedByMember[index].stage != "" {
			staged = append(staged, stagedByMember[index])
		}
	}
	// The source must remain at exactly the inspected cut. This closes the
	// source-copy race without pretending to lock a process outside this API.
	current, err := InspectHashiCorpTargetState(target, sourceDirs, sourceInventoryTime(sourceInventory))
	if err != nil {
		return zero, err
	}
	if !sameHashiCorpStateInventoryMembers(sourceInventory, current) {
		return zero, fmt.Errorf("%w: source state changed while materializing", ErrMigrationMismatch)
	}
	for _, item := range staged {
		if err := os.Rename(item.stage, item.destination); err != nil {
			return zero, fmt.Errorf("%w: publish state for %q: %v", ErrMigrationMismatch, item.node, err)
		}
		if err := utils.SyncDir(filepath.Dir(item.destination)); err != nil {
			return zero, fmt.Errorf("%w: sync state parent for %q: %v", ErrMigrationMismatch, item.node, err)
		}
	}
	result, err := InspectHashiCorpTargetState(target, destinationDirs, sourceInventoryTime(sourceInventory))
	if err != nil {
		return zero, err
	}
	if !sameHashiCorpStateInventoryMembers(sourceInventory, result) {
		return zero, fmt.Errorf("%w: published state differs from source", ErrMigrationMismatch)
	}
	return result, nil
}

// QuarantineHashiCorpTargetState moves prepared member directories out of the
// serving path without deleting them. It validates each directory's identity
// before the rename and is safe to retry after a process crash. It does not
// clear migration markers or authorize a target service.
func QuarantineHashiCorpTargetState(target HashiCorpTargetManifest, destinations map[string]string, quarantineRoot string) error {
	return quarantineHashiCorpTargetState(target, destinations, quarantineRoot, nil)
}

// RollbackHashiCorpAuthoritySeedState loads an initializing seed inventory and
// moves every matching member directory into quarantine. It never deletes
// state and rejects a completed target inventory, so a fresh seed cannot be
// confused with a serving HashiCorp runtime during rollback.
func RollbackHashiCorpAuthoritySeedState(targetManifestPath, seedInventoryPath string, destinations map[string]string, quarantineRoot string) error {
	target, err := LoadHashiCorpTargetManifest(targetManifestPath)
	if err != nil {
		return err
	}
	inventory, err := LoadHashiCorpAuthoritySeedInventory(seedInventoryPath, target)
	if err != nil {
		return err
	}
	return QuarantineHashiCorpAuthoritySeedState(target, inventory, destinations, quarantineRoot)
}

// QuarantineHashiCorpAuthoritySeedState moves initializing fresh-seed member
// directories out of the serving path without deleting them. Both the
// destination and any already-quarantined member are checked against the
// canonical seed inventory. A partially completed rename is safe to retry;
// missing members are rejected instead of being silently treated as done.
func QuarantineHashiCorpAuthoritySeedState(target HashiCorpTargetManifest, inventory HashiCorpAuthoritySeedInventory, destinations map[string]string, quarantineRoot string) error {
	if err := ValidateHashiCorpAuthoritySeedInventory(target, inventory); err != nil {
		return err
	}
	destinationDirs, err := normalizeHashiCorpStateDirectories(target, destinations, false)
	if err != nil {
		return err
	}
	if strings.TrimSpace(quarantineRoot) == "" {
		return fmt.Errorf("%w: invalid HashiCorp seed quarantine root", ErrMigrationMismatch)
	}
	quarantineRoot, err = filepath.Abs(quarantineRoot)
	if err != nil || quarantineRoot == "." || quarantineRoot == string(filepath.Separator) {
		return fmt.Errorf("%w: invalid HashiCorp seed quarantine root", ErrMigrationMismatch)
	}
	if err := rejectHashiCorpStatePathSymlinks(quarantineRoot); err != nil {
		return fmt.Errorf("%w: seed quarantine root path: %v", ErrMigrationMismatch, err)
	}
	for _, destination := range destinationDirs {
		if err := rejectHashiCorpStatePathSymlinks(destination); err != nil {
			return fmt.Errorf("%w: seed destination path: %v", ErrMigrationMismatch, err)
		}
		if pathsOverlapEither(destination, quarantineRoot) {
			return fmt.Errorf("%w: seed quarantine root overlaps destination", ErrMigrationMismatch)
		}
	}
	want := make(map[string]HashiCorpTargetStateRecord, len(inventory.Members))
	for _, record := range inventory.Members {
		want[record.NodeID] = record
	}
	quarantineDirs := make(map[string]string, len(target.Members))
	for _, member := range target.Members {
		quarantineDirs[member.NodeID] = filepath.Join(quarantineRoot, hashicorpStateNodeSuffix(member.NodeID))
	}
	// Preflight the complete member set before creating or renaming anything.
	// A member must be present in exactly one side of the idempotent boundary.
	for _, member := range target.Members {
		destination := destinationDirs[member.NodeID]
		quarantine := quarantineDirs[member.NodeID]
		destinationInfo, destinationErr := os.Lstat(destination)
		if destinationErr != nil && !errors.Is(destinationErr, os.ErrNotExist) {
			return fmt.Errorf("%w: inspect seed destination for %q: %v", ErrMigrationMismatch, member.NodeID, destinationErr)
		}
		quarantineInfo, quarantineErr := os.Lstat(quarantine)
		if quarantineErr != nil && !errors.Is(quarantineErr, os.ErrNotExist) {
			return fmt.Errorf("%w: inspect seed quarantine for %q: %v", ErrMigrationMismatch, member.NodeID, quarantineErr)
		}
		destinationPresent := destinationErr == nil
		quarantinePresent := quarantineErr == nil
		if destinationPresent == quarantinePresent {
			return fmt.Errorf("%w: seed member %q must exist in exactly one destination or quarantine", ErrMigrationMismatch, member.NodeID)
		}
		if destinationPresent {
			if !destinationInfo.IsDir() || destinationInfo.Mode()&os.ModeSymlink != 0 {
				return fmt.Errorf("%w: seed destination for %q is not a regular directory", ErrMigrationMismatch, member.NodeID)
			}
			got, inspectErr := inspectHashiCorpAuthoritySeedMember(target, member, destination)
			if inspectErr != nil {
				return inspectErr
			}
			if got != want[member.NodeID] {
				return fmt.Errorf("%w: seed destination for %q differs from inventory", ErrMigrationMismatch, member.NodeID)
			}
		} else {
			if !quarantineInfo.IsDir() || quarantineInfo.Mode()&os.ModeSymlink != 0 {
				return fmt.Errorf("%w: seed quarantine for %q is not a regular directory", ErrMigrationMismatch, member.NodeID)
			}
			got, inspectErr := inspectHashiCorpAuthoritySeedMember(target, member, quarantine)
			if inspectErr != nil {
				return inspectErr
			}
			if got != want[member.NodeID] {
				return fmt.Errorf("%w: quarantined seed for %q differs from inventory", ErrMigrationMismatch, member.NodeID)
			}
		}
	}
	if info, statErr := os.Lstat(quarantineRoot); statErr == nil {
		if !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
			return fmt.Errorf("%w: seed quarantine root is not a regular directory", ErrMigrationMismatch)
		}
	} else if errors.Is(statErr, os.ErrNotExist) {
		if err := os.MkdirAll(quarantineRoot, 0700); err != nil {
			return err
		}
	} else {
		return statErr
	}
	for _, member := range target.Members {
		destination := destinationDirs[member.NodeID]
		quarantine := quarantineDirs[member.NodeID]
		if _, statErr := os.Lstat(destination); errors.Is(statErr, os.ErrNotExist) {
			continue
		} else if statErr != nil {
			return fmt.Errorf("%w: inspect seed destination before quarantine for %q: %v", ErrMigrationMismatch, member.NodeID, statErr)
		}
		if err := os.Rename(destination, quarantine); err != nil {
			return fmt.Errorf("%w: quarantine seed state for %q: %v", ErrMigrationMismatch, member.NodeID, err)
		}
		if err := utils.SyncDir(filepath.Dir(destination)); err != nil {
			return err
		}
		if err := utils.SyncDir(quarantineRoot); err != nil {
			return err
		}
	}
	return nil
}

func quarantineHashiCorpTargetState(target HashiCorpTargetManifest, destinations map[string]string, quarantineRoot string, expected map[string]HashiCorpTargetStateRecord) error {
	if err := ValidateHashiCorpTargetManifest(target); err != nil {
		return err
	}
	destinationDirs, err := normalizeHashiCorpStateDirectories(target, destinations, false)
	if err != nil {
		return err
	}
	if strings.TrimSpace(quarantineRoot) == "" {
		return fmt.Errorf("%w: invalid HashiCorp quarantine root", ErrMigrationMismatch)
	}
	quarantineRoot, err = filepath.Abs(quarantineRoot)
	if err != nil || quarantineRoot == "." {
		return fmt.Errorf("%w: invalid HashiCorp quarantine root", ErrMigrationMismatch)
	}
	if err := rejectHashiCorpStatePathSymlinks(quarantineRoot); err != nil {
		return fmt.Errorf("%w: quarantine root path: %v", ErrMigrationMismatch, err)
	}
	for _, destination := range destinationDirs {
		if pathsOverlapEither(destination, quarantineRoot) {
			return fmt.Errorf("%w: quarantine root overlaps destination", ErrMigrationMismatch)
		}
	}
	type quarantineAction struct {
		member      HashiCorpTargetMember
		destination string
		quarantine  string
	}
	actions := make([]quarantineAction, 0, len(target.Members))
	for _, member := range target.Members {
		destination := destinationDirs[member.NodeID]
		quarantine := filepath.Join(quarantineRoot, hashicorpStateNodeSuffix(member.NodeID))
		if info, statErr := os.Lstat(destination); errors.Is(statErr, os.ErrNotExist) {
			if qInfo, qErr := os.Lstat(quarantine); qErr == nil {
				if !qInfo.IsDir() || qInfo.Mode()&os.ModeSymlink != 0 {
					return fmt.Errorf("%w: quarantine for %q is not a regular directory", ErrMigrationMismatch, member.NodeID)
				}
				got, inspectErr := inspectHashiCorpTargetStateMember(target, member, quarantine)
				if inspectErr != nil {
					return inspectErr
				}
				if want, ok := expected[member.NodeID]; expected != nil && (!ok || got != want) {
					return fmt.Errorf("%w: quarantine state for %q differs from published inventory", ErrMigrationMismatch, member.NodeID)
				}
				continue
			} else if errors.Is(qErr, os.ErrNotExist) {
				continue
			} else {
				return qErr
			}
		} else if statErr != nil {
			return statErr
		} else if !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
			return fmt.Errorf("%w: destination state for %q is not a regular directory", ErrMigrationMismatch, member.NodeID)
		}
		got, inspectErr := inspectHashiCorpTargetStateMember(target, member, destination)
		if inspectErr != nil {
			return inspectErr
		}
		if want, ok := expected[member.NodeID]; expected != nil && (!ok || got != want) {
			return fmt.Errorf("%w: destination state for %q differs from published inventory", ErrMigrationMismatch, member.NodeID)
		}
		if _, statErr := os.Lstat(quarantine); statErr == nil {
			return fmt.Errorf("%w: quarantine for %q already exists", ErrMigrationMismatch, member.NodeID)
		} else if !errors.Is(statErr, os.ErrNotExist) {
			return statErr
		}
		actions = append(actions, quarantineAction{member: member, destination: destination, quarantine: quarantine})
	}
	if info, statErr := os.Lstat(quarantineRoot); statErr == nil {
		if !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
			return fmt.Errorf("%w: quarantine root is not a regular directory", ErrMigrationMismatch)
		}
	} else if errors.Is(statErr, os.ErrNotExist) {
		if len(actions) == 0 {
			return nil
		}
		if err := os.MkdirAll(quarantineRoot, 0700); err != nil {
			return err
		}
	} else {
		return statErr
	}
	for _, action := range actions {
		if err := os.Rename(action.destination, action.quarantine); err != nil {
			return fmt.Errorf("%w: quarantine state for %q: %v", ErrMigrationMismatch, action.member.NodeID, err)
		}
		if err := utils.SyncDir(filepath.Dir(action.destination)); err != nil {
			return err
		}
		if err := utils.SyncDir(quarantineRoot); err != nil {
			return err
		}
	}
	return nil
}

func normalizeHashiCorpStateDirectories(target HashiCorpTargetManifest, directories map[string]string, source bool) (map[string]string, error) {
	if len(directories) != len(target.Members) {
		return nil, fmt.Errorf("%w: HashiCorp state directory count does not match target members", ErrMigrationMismatch)
	}
	result := make(map[string]string, len(directories))
	for _, member := range target.Members {
		path, ok := directories[member.NodeID]
		if !ok || strings.TrimSpace(path) == "" {
			return nil, fmt.Errorf("%w: missing HashiCorp state directory for %q", ErrMigrationMismatch, member.NodeID)
		}
		path, err := filepath.Abs(path)
		if err != nil || path == "." {
			return nil, fmt.Errorf("%w: invalid HashiCorp state path for %q", ErrMigrationMismatch, member.NodeID)
		}
		if err := rejectHashiCorpStatePathSymlinks(path); err != nil {
			return nil, err
		}
		if _, err := stateMemberPathComponent(member.NodeID); err != nil {
			return nil, err
		}
		if source {
			info, err := os.Lstat(path)
			if err != nil || !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
				return nil, fmt.Errorf("%w: source state for %q is not a regular directory", ErrMigrationMismatch, member.NodeID)
			}
		}
		result[member.NodeID] = path
	}
	for left, leftPath := range result {
		for right, rightPath := range result {
			if left != right && pathsOverlap(leftPath, rightPath) {
				return nil, fmt.Errorf("%w: state paths for %q and %q overlap", ErrMigrationMismatch, left, right)
			}
		}
	}
	return result, nil
}

// ValidateHashiCorpStateDirectories normalizes and validates an exact
// member-to-directory map for read-only inspection or control-copy planning.
// It rejects missing/extra members, unsafe node IDs, symlinked ancestors and
// overlapping member paths. Source directories must already be regular
// directories; destinations may not exist yet and are only checked for safe
// paths here.
func ValidateHashiCorpStateDirectories(target HashiCorpTargetManifest, directories map[string]string, source bool) (map[string]string, error) {
	return normalizeHashiCorpStateDirectories(target, directories, source)
}

// ValidateHashiCorpStateDirectoryOverlap rejects any source/control path pair
// that shares a parent/child relation in either direction. The caller remains
// responsible for validating each map's own member set.
func ValidateHashiCorpStateDirectoryOverlap(sources, destinations map[string]string) error {
	return rejectHashiCorpStatePathOverlap(sources, destinations)
}

func rejectHashiCorpStatePathSymlinks(path string) error {
	for current := filepath.Clean(path); ; current = filepath.Dir(current) {
		info, err := os.Lstat(current)
		if err == nil {
			if info.Mode()&os.ModeSymlink != 0 {
				return fmt.Errorf("%w: HashiCorp state path contains symlink %s", ErrMigrationMismatch, current)
			}
		} else if !errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("%w: inspect HashiCorp state path %s: %v", ErrMigrationMismatch, current, err)
		}
		parent := filepath.Dir(current)
		if parent == current {
			return nil
		}
	}
}

func rejectHashiCorpStatePathOverlap(sources, destinations map[string]string) error {
	for _, source := range sources {
		for _, destination := range destinations {
			if pathsOverlapEither(source, destination) {
				return fmt.Errorf("%w: source and destination state paths overlap", ErrMigrationMismatch)
			}
		}
	}
	return nil
}

func pathsOverlap(left, right string) bool {
	rel, err := filepath.Rel(left, right)
	return err == nil && (rel == "." || (rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator))))
}

func pathsOverlapEither(left, right string) bool {
	return pathsOverlap(left, right) || pathsOverlap(right, left)
}

func stateMemberPathComponent(nodeID string) (string, error) {
	if nodeID == "" || nodeID == "." || nodeID == ".." || filepath.Base(nodeID) != nodeID || strings.ContainsAny(nodeID, `/\\`) {
		return "", fmt.Errorf("%w: unsafe HashiCorp member node id %q", ErrMigrationMismatch, nodeID)
	}
	return nodeID, nil
}

func hashicorpStateNodeSuffix(nodeID string) string {
	sum := sha256.Sum256([]byte(nodeID))
	return hex.EncodeToString(sum[:])
}

func copyHashiCorpStateTree(source, destination string) error {
	if err := os.Mkdir(destination, 0700); err != nil {
		return fmt.Errorf("%w: create HashiCorp state staging directory: %v", ErrMigrationMismatch, err)
	}
	var copied uint64
	var directories []string
	err := filepath.WalkDir(source, func(path string, entry os.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		info, err := entry.Info()
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(source, path)
		if err != nil {
			return err
		}
		if rel == "." {
			directories = append(directories, destination)
			return nil
		}
		target := filepath.Join(destination, rel)
		if entry.Type()&os.ModeSymlink != 0 || info.Mode()&os.ModeSymlink != 0 {
			return fmt.Errorf("%w: HashiCorp state contains symlink %s", ErrMigrationMismatch, rel)
		}
		if entry.IsDir() {
			if err := os.Mkdir(target, info.Mode().Perm()); err != nil {
				return err
			}
			directories = append(directories, target)
			return nil
		}
		if !info.Mode().IsRegular() {
			return fmt.Errorf("%w: HashiCorp state contains unsupported file %s", ErrMigrationMismatch, rel)
		}
		if uint64(info.Size()) > maxStateInventoryBytes-copied {
			return fmt.Errorf("%w: HashiCorp state exceeds copy limit", ErrMigrationMismatch)
		}
		remaining := maxStateInventoryBytes - copied
		openLimit := int64(remaining)
		if openLimit <= 0 {
			openLimit = 1 // permit a zero-byte file after the aggregate limit is exact
		}
		in, sourceInfo, err := openHashiCorpRegularFile(path, openLimit)
		if err != nil {
			return err
		}
		out, err := os.OpenFile(target, os.O_WRONLY|os.O_CREATE|os.O_EXCL, info.Mode().Perm())
		if err != nil {
			_ = in.Close()
			return err
		}
		written, copyErr := io.Copy(out, io.LimitReader(in, int64(remaining)+1))
		if copyErr == nil && (written > int64(remaining) || written != sourceInfo.Size()) {
			copyErr = fmt.Errorf("HashiCorp state changed or exceeds copy limit")
		}
		if copyErr == nil {
			if after, statErr := in.Stat(); statErr != nil {
				copyErr = statErr
			} else if after.Size() != sourceInfo.Size() {
				copyErr = fmt.Errorf("HashiCorp state changed during copy")
			}
		}
		if copyErr == nil {
			copyErr = out.Sync()
		}
		closeErr := errors.Join(in.Close(), out.Close())
		if err := errors.Join(copyErr, closeErr); err != nil {
			return err
		}
		copied += uint64(written)
		return nil
	})
	if err != nil {
		return fmt.Errorf("%w: copy HashiCorp state: %v", ErrMigrationMismatch, err)
	}
	sort.Slice(directories, func(i, j int) bool { return len(directories[i]) > len(directories[j]) })
	for _, directory := range directories {
		if err := utils.SyncDir(directory); err != nil {
			return fmt.Errorf("%w: sync HashiCorp state directory: %v", ErrMigrationMismatch, err)
		}
	}
	return nil
}

func nowUTC() time.Time { return time.Now().UTC() }

func sourceInventoryTime(inventory HashiCorpTargetStateInventory) time.Time {
	t, _ := time.Parse(time.RFC3339, inventory.CreatedAt)
	return t
}

func sameHashiCorpStateInventoryMembers(left, right HashiCorpTargetStateInventory) bool {
	return left.MigrationID == right.MigrationID && left.TargetDigest == right.TargetDigest &&
		len(left.Members) == len(right.Members) && slicesEqual(left.Members, right.Members)
}

func slicesEqual(left, right []HashiCorpTargetStateRecord) bool {
	if len(left) != len(right) {
		return false
	}
	for i := range left {
		if left[i] != right[i] {
			return false
		}
	}
	return true
}
