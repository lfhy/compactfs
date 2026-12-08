package backend

import (
	"bytes"
	"context"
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

	"github.com/lfhy/compactfs/utils"
)

const (
	arrayRebuildStateFormat    = "compactfs-array-rebuild-state"
	arrayRebuildStateVersion   = uint32(2)
	arrayRebuildStateVersionV1 = uint32(1)

	arrayRebuildIdle       = "idle"
	arrayRebuildRebuilding = "rebuilding"
	arrayRebuildComplete   = "complete"
	arrayRebuildFailed     = "failed"

	arrayRebuildBusyAttempts = 5
	arrayRebuildBusyDelay    = 10 * time.Millisecond
)

// ArrayRebuildOptions selects the operator-owned sidecar directory for rebuild
// progress. The directory is outside every member namespace so enabling rebuild
// does not change the CPFSAO01 object, superblock or part formats.
type ArrayRebuildOptions struct {
	StateDirectory string
	// Restart begins a fresh scan even when a previous run already completed.
	// Without it, a completed state is returned unchanged and a rebuilding or
	// failed state resumes after its durable cursor.
	Restart bool
	// UnavailableMembers lists member IDs explicitly declared unreadable by the
	// operator. A tolerant rebuild may skip writes and record pending repairs for
	// exactly these members; any other read error remains fail closed. The list
	// is persisted in version-2 state so a resumed run keeps the same policy.
	UnavailableMembers []string
}

// ArrayRebuildStatus is the durable, operator-visible progress of one array
// rebuild. Processed counts keys at or before Cursor in the current scan;
// Repaired counts live objects rewritten in this run. A failed run stops at the
// first object it could not repair and keeps Cursor on the previous success, so
// a retry starts with that object instead of silently skipping it.
type ArrayRebuildStatus struct {
	Format             string                      `json:"format"`
	Version            uint32                      `json:"version"`
	Array              string                      `json:"array"`
	Level              string                      `json:"level"`
	State              string                      `json:"state"`
	StartedAt          string                      `json:"started_at,omitempty"`
	UpdatedAt          string                      `json:"updated_at,omitempty"`
	Total              int                         `json:"total"`
	Processed          int                         `json:"processed"`
	Repaired           int                         `json:"repaired"`
	Failed             int                         `json:"failed"`
	Cursor             string                      `json:"cursor,omitempty"`
	LastError          string                      `json:"last_error,omitempty"`
	UnavailableMembers []string                    `json:"unavailable_members,omitempty"`
	PendingRepairs     []arrayRebuildPendingRepair `json:"pending_repairs,omitempty"`
}

type arrayRebuildState struct {
	Format             string                      `json:"format"`
	Version            uint32                      `json:"version"`
	Array              string                      `json:"array"`
	Level              string                      `json:"level"`
	State              string                      `json:"state"`
	StartedAt          string                      `json:"started_at,omitempty"`
	UpdatedAt          string                      `json:"updated_at,omitempty"`
	Total              int                         `json:"total"`
	Processed          int                         `json:"processed"`
	Repaired           int                         `json:"repaired"`
	Failed             int                         `json:"failed"`
	Cursor             string                      `json:"cursor,omitempty"`
	LastError          string                      `json:"last_error,omitempty"`
	UnavailableMembers []string                    `json:"unavailable_members,omitempty"`
	PendingRepairs     []arrayRebuildPendingRepair `json:"pending_repairs,omitempty"`
}

// arrayRebuildPendingRepair records that a key's available replicas were
// rewritten while the listed members were explicitly declared unavailable. A
// later run without those declarations must revisit the key so the pending
// members converge on the exact same commit record and parts.
type arrayRebuildPendingRepair struct {
	Key     string   `json:"key"`
	Members []string `json:"members"`
}

// arrayRebuildStepHook is a package-private test seam. It runs before each
// object's foreground Repair, outside every mutation lock, so tests can cancel
// deterministically or observe a write landing during the rebuild window.
var arrayRebuildStepHook func(key string) error

func (a *Array) rebuildStateDirectory(options ArrayRebuildOptions, create bool) (string, error) {
	if a == nil {
		return "", errors.New("array is nil")
	}
	if strings.TrimSpace(options.StateDirectory) == "" {
		return "", errors.New("array rebuild requires an operator-owned state directory")
	}
	directory, err := filepath.Abs(options.StateDirectory)
	if err != nil {
		return "", fmt.Errorf("array rebuild state directory: %w", err)
	}
	info, statErr := os.Lstat(directory)
	if statErr == nil {
		if !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
			return "", errors.New("array rebuild state directory must be a regular directory")
		}
		resolved, err := filepath.EvalSymlinks(directory)
		if err != nil || resolved != directory {
			return "", fmt.Errorf("array rebuild state directory must be symlink-free: %s", directory)
		}
		return directory, nil
	}
	if !errors.Is(statErr, os.ErrNotExist) {
		return "", fmt.Errorf("inspect array rebuild state directory: %w", statErr)
	}
	if !create {
		return directory, nil
	}
	if err := utils.MkdirAll(directory, 0o700); err != nil {
		return "", fmt.Errorf("create array rebuild state directory: %w", err)
	}
	if err := utils.SyncDir(filepath.Dir(directory)); err != nil {
		return "", fmt.Errorf("persist array rebuild state directory: %w", err)
	}
	return directory, nil
}

func arrayRebuildStatePath(directory, identity string) string {
	sum := sha256.Sum256([]byte(identity))
	return filepath.Join(directory, "array-rebuild-"+hex.EncodeToString(sum[:8])+".json")
}

func (a *Array) rebuildStatePath(options ArrayRebuildOptions, create bool) (string, error) {
	directory, err := a.rebuildStateDirectory(options, create)
	if err != nil {
		return "", err
	}
	return arrayRebuildStatePath(directory, a.StorageIdentity()), nil
}

// ReadRebuildStatus loads the durable status without touching member data. An
// absent state file is reported as idle; an unreadable, unknown-version or
// different-array file fails closed.
func (a *Array) ReadRebuildStatus(options ArrayRebuildOptions) (ArrayRebuildStatus, error) {
	var zero ArrayRebuildStatus
	path, err := a.rebuildStatePath(options, false)
	if err != nil {
		return zero, err
	}
	state, exists, err := loadArrayRebuildState(path, a.StorageIdentity(), a.options.Level)
	if err != nil {
		return zero, err
	}
	if !exists {
		return ArrayRebuildStatus{
			Format: arrayRebuildStateFormat, Version: arrayRebuildStateVersion,
			Array: a.StorageIdentity(), Level: a.options.Level, State: arrayRebuildIdle,
		}, nil
	}
	return state.status(), nil
}

// RunRebuild verifies every object discoverable from a reachable member and
// repairs it through the existing per-object Repair path. It is intentionally
// blocking and resumable: callers may run it in a maintenance goroutine while
// normal reads and writes continue. Selected-group writes keep the existing
// fail-closed rule until the replacement member has a superblock; once its
// first object is repaired, new writes to that group include it normally.
//
// The scan is bounded by objects present on at least one reachable member.
// RAID0 refuses to start when a member is missing because object keys on that
// member are not recoverable. A different-array state file, a corrupt record
// set or an unrecoverable object stops the run at the previous cursor.
func (a *Array) RunRebuild(ctx context.Context, options ArrayRebuildOptions) (ArrayRebuildStatus, error) {
	var zero ArrayRebuildStatus
	if ctx == nil {
		return zero, errors.New("array rebuild context required")
	}
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	if len(options.UnavailableMembers) > 0 {
		return zero, errors.New("array rebuild with operator-declared unavailable members is not implemented")
	}
	path, err := a.rebuildStatePath(options, true)
	if err != nil {
		return zero, err
	}
	release, err := utils.LockState(path)
	if err != nil {
		return zero, fmt.Errorf("array rebuild state directory is already in use: %w", err)
	}
	defer release()
	identity, level := a.StorageIdentity(), a.options.Level
	previous, exists, err := loadArrayRebuildState(path, identity, level)
	if err != nil {
		return zero, err
	}
	now := time.Now().UTC()
	unavailable, err := normalizeArrayRebuildMemberIDs(options.UnavailableMembers)
	if err != nil {
		return zero, err
	}
	state := arrayRebuildState{
		Format: arrayRebuildStateFormat, Version: arrayRebuildStateVersion,
		Array: identity, Level: level, State: arrayRebuildRebuilding,
		StartedAt: now.Format(time.RFC3339Nano), UpdatedAt: now.Format(time.RFC3339Nano),
		UnavailableMembers: unavailable,
	}
	if exists {
		if previous.State == arrayRebuildComplete && !options.Restart {
			return previous.status(), nil
		}
		if !options.Restart {
			state.StartedAt = previous.StartedAt
			if state.StartedAt == "" {
				state.StartedAt = state.UpdatedAt
			}
			state.Cursor = previous.Cursor
			state.PendingRepairs = append(state.PendingRepairs, previous.PendingRepairs...)
		}
	}

	keys, err := a.rebuildInventory(ctx)
	if err != nil {
		return state.status(), err
	}
	state.Total = len(keys)
	state.Processed = countArrayRebuildKeysThrough(keys, state.Cursor)
	if err := publishArrayRebuildState(path, state); err != nil {
		return state.status(), err
	}

	for _, key := range keys {
		if key <= state.Cursor {
			continue
		}
		if err := ctx.Err(); err != nil {
			state.UpdatedAt = time.Now().UTC().Format(time.RFC3339Nano)
			if persistErr := publishArrayRebuildState(path, state); persistErr != nil {
				return state.status(), errors.Join(err, persistErr)
			}
			return state.status(), err
		}
		if arrayRebuildStepHook != nil {
			if err := arrayRebuildStepHook(key); err != nil {
				return state.status(), err
			}
		}
		if err := ctx.Err(); err != nil {
			state.UpdatedAt = time.Now().UTC().Format(time.RFC3339Nano)
			if persistErr := publishArrayRebuildState(path, state); persistErr != nil {
				return state.status(), errors.Join(err, persistErr)
			}
			return state.status(), err
		}
		repairErr := a.repairForRebuild(ctx, key)
		if repairErr != nil && !errors.Is(repairErr, ErrNotFound) {
			state.State = arrayRebuildFailed
			state.Failed = 1
			state.LastError = fmt.Sprintf("%s: %v", key, repairErr)
			state.UpdatedAt = time.Now().UTC().Format(time.RFC3339Nano)
			if persistErr := publishArrayRebuildState(path, state); persistErr != nil {
				return state.status(), errors.Join(repairErr, persistErr)
			}
			return state.status(), fmt.Errorf("array rebuild stopped at %q: %w", key, repairErr)
		}
		if repairErr == nil {
			state.Repaired++
		}
		state.Cursor = key
		state.Processed++
		state.UpdatedAt = time.Now().UTC().Format(time.RFC3339Nano)
		if err := publishArrayRebuildState(path, state); err != nil {
			return state.status(), err
		}
	}
	state.State = arrayRebuildComplete
	state.LastError = ""
	state.Failed = 0
	state.Processed = len(keys)
	state.UpdatedAt = time.Now().UTC().Format(time.RFC3339Nano)
	if err := publishArrayRebuildState(path, state); err != nil {
		return state.status(), err
	}
	return state.status(), nil
}

func (a *Array) repairForRebuild(ctx context.Context, key string) error {
	var err error
	for attempt := 0; attempt < arrayRebuildBusyAttempts; attempt++ {
		err = a.Repair(ctx, key)
		if !errors.Is(err, ErrArrayBusy) {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Duration(attempt+1) * arrayRebuildBusyDelay):
		}
	}
	return err
}

// rebuildInventory unions commit-record keys from reachable members. It does
// not call List/Put/Delete, so it neither opens a write path nor requires every
// member to be present. A member that cannot enumerate still contributes its
// keys through other reachable copies of the same record.
func (a *Array) rebuildInventory(ctx context.Context) ([]string, error) {
	if strings.EqualFold(a.options.Level, "raid0") {
		for index := range a.options.Members {
			if err := a.checkMember(ctx, index); err != nil {
				return nil, fmt.Errorf("%w: raid0 has no redundancy to rebuild member %q", ErrArrayUnavailable, a.options.Members[index].ID)
			}
		}
	}
	keys := make(map[string]struct{})
	reachable := 0
	for index := range a.options.Members {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if err := a.checkMember(ctx, index); err != nil {
			continue
		}
		reachable++
		objects, err := a.options.Members[index].Backend.List(ctx, arrayPrefix+"objects/")
		if err != nil {
			continue
		}
		for _, object := range objects {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			record, err := a.readRebuildRecord(ctx, index, object.Key)
			if err != nil {
				continue
			}
			keys[record.key] = struct{}{}
		}
	}
	if reachable == 0 {
		return nil, fmt.Errorf("%w: no array member can enumerate objects", ErrArrayUnavailable)
	}
	result := make([]string, 0, len(keys))
	for key := range keys {
		result = append(result, key)
	}
	sort.Strings(result)
	return result, nil
}

func (a *Array) readRebuildRecord(ctx context.Context, index int, objectKey string) (*arrayRecord, error) {
	r, err := a.options.Members[index].Backend.Get(ctx, objectKey)
	if err != nil {
		return nil, err
	}
	data, readErr := io.ReadAll(io.LimitReader(contextReader{ctx, r}, 64<<10))
	readErr = errors.Join(readErr, r.Close())
	if readErr != nil {
		return nil, readErr
	}
	record, err := a.parseRecord(data, "")
	if err != nil {
		return nil, err
	}
	if arrayRecordKey(record.key) != objectKey {
		return nil, ErrArrayLayout
	}
	return record, nil
}

func countArrayRebuildKeysThrough(keys []string, cursor string) int {
	if cursor == "" {
		return 0
	}
	return sort.SearchStrings(keys, cursor+"\x00")
}

func publishArrayRebuildState(path string, state arrayRebuildState) error {
	if state.Version != arrayRebuildStateVersion {
		return errors.New("array rebuild state publication requires the current version")
	}
	unavailable, err := normalizeArrayRebuildMemberIDs(state.UnavailableMembers)
	if err != nil {
		return err
	}
	state.UnavailableMembers = unavailable
	pending, err := normalizeArrayRebuildPendingRepairs(state.PendingRepairs)
	if err != nil {
		return err
	}
	state.PendingRepairs = pending
	if err := state.validate(); err != nil {
		return err
	}
	raw, err := json.Marshal(state)
	if err != nil {
		return fmt.Errorf("encode array rebuild state: %w", err)
	}
	directory := filepath.Dir(path)
	file, err := os.CreateTemp(directory, ".array-rebuild-*.tmp")
	if err != nil {
		return fmt.Errorf("create array rebuild state: %w", err)
	}
	temporary := file.Name()
	defer func() { _ = os.Remove(temporary) }()
	if err := file.Chmod(0o600); err != nil {
		_ = file.Close()
		return err
	}
	if _, err := file.Write(raw); err != nil {
		_ = file.Close()
		return err
	}
	if err := file.Sync(); err != nil {
		_ = file.Close()
		return err
	}
	if err := file.Close(); err != nil {
		return err
	}
	if err := os.Rename(temporary, path); err != nil {
		return err
	}
	return utils.SyncDir(directory)
}

func loadArrayRebuildState(path, identity, level string) (arrayRebuildState, bool, error) {
	var zero arrayRebuildState
	raw, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return zero, false, nil
	}
	if err != nil {
		return zero, false, fmt.Errorf("read array rebuild state: %w", err)
	}
	var state arrayRebuildState
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&state); err != nil {
		return zero, false, fmt.Errorf("decode array rebuild state: %w", err)
	}
	if err := decoder.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		return zero, false, errors.New("decode array rebuild state: trailing data")
	}
	if err := state.validate(); err != nil {
		return zero, false, err
	}
	if state.Array != identity || state.Level != level {
		return zero, false, errors.New("array rebuild state belongs to a different array identity or layout")
	}
	return state, true, nil
}

func (s arrayRebuildState) validate() error {
	if s.Format != arrayRebuildStateFormat || (s.Version != arrayRebuildStateVersion && s.Version != arrayRebuildStateVersionV1) {
		return errors.New("array rebuild state format or version is not supported")
	}
	if s.Version == arrayRebuildStateVersionV1 {
		if len(s.UnavailableMembers) != 0 || len(s.PendingRepairs) != 0 {
			return errors.New("array rebuild state v1 cannot carry v2 availability evidence")
		}
	} else {
		if err := validateArrayRebuildMemberIDs(s.UnavailableMembers); err != nil {
			return fmt.Errorf("array rebuild unavailable members: %w", err)
		}
		if err := validateArrayRebuildPendingRepairs(s.PendingRepairs); err != nil {
			return fmt.Errorf("array rebuild pending repairs: %w", err)
		}
	}
	if strings.TrimSpace(s.Array) == "" || strings.TrimSpace(s.Level) == "" {
		return errors.New("array rebuild state is missing its array identity or layout")
	}
	switch s.State {
	case arrayRebuildIdle, arrayRebuildRebuilding, arrayRebuildComplete, arrayRebuildFailed:
	default:
		return fmt.Errorf("array rebuild state %q is not supported", s.State)
	}
	if s.Total < 0 || s.Processed < 0 || s.Repaired < 0 || s.Failed < 0 || s.Processed > s.Total {
		return errors.New("array rebuild state has negative or inconsistent counters")
	}
	if s.UpdatedAt == "" {
		return errors.New("array rebuild state has no update time")
	}
	if s.StartedAt != "" {
		if _, err := time.Parse(time.RFC3339Nano, s.StartedAt); err != nil {
			return fmt.Errorf("array rebuild started_at: %w", err)
		}
	}
	if _, err := time.Parse(time.RFC3339Nano, s.UpdatedAt); err != nil {
		return fmt.Errorf("array rebuild updated_at: %w", err)
	}
	return nil
}

func (s arrayRebuildState) status() ArrayRebuildStatus {
	return ArrayRebuildStatus{
		Format: s.Format, Version: s.Version, Array: s.Array, Level: s.Level,
		State: s.State, StartedAt: s.StartedAt, UpdatedAt: s.UpdatedAt,
		Total: s.Total, Processed: s.Processed, Repaired: s.Repaired,
		Failed: s.Failed, Cursor: s.Cursor, LastError: s.LastError,
		UnavailableMembers: append([]string(nil), s.UnavailableMembers...),
		PendingRepairs:     append([]arrayRebuildPendingRepair(nil), s.PendingRepairs...),
	}
}

func normalizeArrayRebuildMemberIDs(ids []string) ([]string, error) {
	seen := make(map[string]struct{}, len(ids))
	result := make([]string, 0, len(ids))
	for _, id := range ids {
		trimmed := strings.TrimSpace(id)
		if trimmed == "" || trimmed != id {
			return nil, errors.New("unavailable member ID must be nonempty and canonical")
		}
		if _, duplicate := seen[trimmed]; duplicate {
			continue
		}
		seen[trimmed] = struct{}{}
		result = append(result, trimmed)
	}
	sort.Strings(result)
	return result, nil
}

func validateArrayRebuildMemberIDs(ids []string) error {
	for index, id := range ids {
		if strings.TrimSpace(id) == "" || id != strings.TrimSpace(id) {
			return errors.New("unavailable member ID is empty or noncanonical")
		}
		if index > 0 && id <= ids[index-1] {
			return errors.New("unavailable members are not sorted and unique")
		}
	}
	return nil
}

func normalizeArrayRebuildPendingRepairs(entries []arrayRebuildPendingRepair) ([]arrayRebuildPendingRepair, error) {
	result := make([]arrayRebuildPendingRepair, 0, len(entries))
	seen := make(map[string]struct{}, len(entries))
	for _, entry := range entries {
		if strings.TrimSpace(entry.Key) == "" || entry.Key != strings.TrimSpace(entry.Key) {
			return nil, errors.New("pending repair key must be nonempty and canonical")
		}
		if _, duplicate := seen[entry.Key]; duplicate {
			return nil, fmt.Errorf("pending repair key %q is duplicated", entry.Key)
		}
		seen[entry.Key] = struct{}{}
		members, err := normalizeArrayRebuildMemberIDs(entry.Members)
		if err != nil {
			return nil, fmt.Errorf("pending repair %q: %w", entry.Key, err)
		}
		result = append(result, arrayRebuildPendingRepair{Key: entry.Key, Members: members})
	}
	sort.Slice(result, func(i, j int) bool { return result[i].Key < result[j].Key })
	return result, nil
}

func validateArrayRebuildPendingRepairs(entries []arrayRebuildPendingRepair) error {
	for index, entry := range entries {
		if strings.TrimSpace(entry.Key) == "" || entry.Key != strings.TrimSpace(entry.Key) {
			return errors.New("pending repair key is empty or noncanonical")
		}
		if index > 0 && entry.Key <= entries[index-1].Key {
			return errors.New("pending repairs are not sorted and unique by key")
		}
		if len(entry.Members) == 0 {
			return fmt.Errorf("pending repair %q has no unavailable members", entry.Key)
		}
		if err := validateArrayRebuildMemberIDs(entry.Members); err != nil {
			return fmt.Errorf("pending repair %q: %w", entry.Key, err)
		}
	}
	return nil
}
