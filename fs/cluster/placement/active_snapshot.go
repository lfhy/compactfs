package placement

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"time"

	"github.com/lfhy/compactfs/utils"
	bolt "go.etcd.io/bbolt"
)

var (
	ErrStoreClosed               = errors.New("placement store is closed")
	ErrStoreUnavailable          = errors.New("placement store is unavailable after a failed replacement")
	ErrActiveSnapshotBusy        = errors.New("placement store is busy with snapshot replacement")
	ErrActiveSnapshotChanged     = errors.New("placement store changed while a snapshot was staged")
	ErrActiveSnapshotStale       = errors.New("active placement snapshot is older than the open store")
	ErrActiveSnapshotUnsequenced = errors.New("active placement snapshot requires authority-sequenced writes")
	ErrActiveSnapshotCleanup     = errors.New("active placement snapshot installed with cleanup error")
)

// activeSnapshotSyncDir is an in-package fault-injection point for exercising
// the durability boundary after the active candidate has already been synced.
var activeSnapshotSyncDir = utils.SyncDir

// activeSnapshotStage is an in-package fault-injection point. Tests coordinate
// real concurrent operations and file failures without replacing bbolt or the
// Store with a mock.
type activeSnapshotStage uint8

const (
	activeSnapshotExclusive activeSnapshotStage = iota
	activeSnapshotBeforeClose
	activeSnapshotAfterReplace
	activeSnapshotBeforeOpen
	activeSnapshotAfterOpen
)

func (s *Store) operationError() error {
	if s.closed {
		return ErrStoreClosed
	}
	if s.failure != nil {
		return fmt.Errorf("%w: %v", ErrStoreUnavailable, s.failure)
	}
	return nil
}

func (s *Store) beginOperation(ctx context.Context) error {
	return s.beginOperationMode(ctx, false)
}

// operationSessionKey marks a context created by an operation that already
// holds this Store's operation gate, such as GC's Freeze/Roots/Check callbacks.
// A public read or write issued with that context is admitted while a
// replacement writer waits, and remains counted in active so the writer still
// drains it before excluding the database. The session is invalidated by its
// outer operation before that operation releases its own admission, so a
// goroutine retaining the context cannot keep bypassing a queued writer.
type operationSessionKey struct{}

type operationSession struct {
	store  *storeState
	active atomic.Bool
}

func (s *Store) withOperationSession(ctx context.Context) (context.Context, *operationSession) {
	session := &operationSession{store: s.storeState}
	session.active.Store(true)
	s.storeState.sessions.Add(1)
	return context.WithValue(ctx, operationSessionKey{}, session), session
}

func (session *operationSession) invalidate() {
	if session == nil || !session.active.CompareAndSwap(true, false) {
		return
	}
	session.store.sessions.Add(-1)
}

func (s *Store) hasOperationSession(ctx context.Context) bool {
	session, _ := ctx.Value(operationSessionKey{}).(*operationSession)
	return session != nil && session.store == s.storeState && session.active.Load()
}

func (s *Store) beginAuthorityApply(ctx context.Context) error {
	return s.beginOperationMode(ctx, s.operationMu.commitInProgress())
}

func (s *Store) beginOperationMode(ctx context.Context, authorityApply bool) error {
	if err := s.operationMu.begin(ctx, authorityApply, s.hasOperationSession(ctx)); err != nil {
		return err
	}
	if err := s.operationError(); err != nil {
		s.operationMu.end()
		return err
	}
	if err := ctx.Err(); err != nil {
		s.operationMu.end()
		return err
	}
	return nil
}

func (s *Store) endOperation() { s.operationMu.end() }

func (s *Store) beginExclusive(ctx context.Context) error {
	if s.hasOperationSession(ctx) {
		return ErrActiveSnapshotBusy
	}
	if err := s.operationMu.beginExclusive(ctx); err != nil {
		return err
	}
	if err := s.operationError(); err != nil {
		s.operationMu.endExclusive()
		return err
	}
	if err := ctx.Err(); err != nil {
		s.operationMu.endExclusive()
		return err
	}
	return nil
}

func (s *Store) endExclusive() { s.operationMu.endExclusive() }

func (s *Store) poison(err error) error {
	s.failure = errors.Join(s.failure, err)
	return errors.Join(ErrStoreUnavailable, err)
}

// InstallActiveSnapshot replaces the database behind one open root Store with
// a locally rebased copy of a canonical placement snapshot. The input and
// expectation have the same meaning as InstallSnapshot: StorageIdentity is the
// trusted local identity expected by this Store, while SourceStorageIdentity
// identifies the incoming stream. A differing source is validated, rebased in
// private staging, fingerprinted and only then installed.
//
// All Store database operations are excluded for the replacement window. The
// candidate is installed and fully validated in a private sibling before the
// current bbolt handle is closed. The old path is retained as a hard-link
// backup, the candidate is atomically renamed into place and the parent is
// synced before the new handle is opened and its volume routing is rebuilt.
// On recoverable failure the old path is restored and reopened. A failure to
// close the current handle, or to restore and reopen it, poisons the Store:
// subsequent operations fail with ErrStoreUnavailable until the process reopens
// the path. A successful swap preserves a local identity pin.
//
// This is a local storage primitive, not an Authority/Raft integration. The
// caller must serialize it with the trusted snapshot cut and any tail replay,
// and must reject cuts older than the current Authority watermark before
// relying on the result. A candidate older than this Store's placement-domain
// applied marker is rejected with ErrActiveSnapshotStale. Prepared upload
// plans issued before the swap are fenced by an in-memory generation and their
// capacity reservations are cleared, so Publish fails closed instead of
// publishing against a snapshot that they did not plan against. Immediately
// before publication, the opened candidate handle is reconciled with the
// active path inode; divergence poisons the Store and leaves the unique
// old-database backup in place. Published and Durable describe the final active
// path; both are true only for an installed, reopened and durable swap. Once
// that durable swap has succeeded, a failure to remove the old backup or to
// sync the directory is returned with ErrActiveSnapshotCleanup while Published
// and Durable remain true: the new active database stays installed, usable and
// durable, and any surviving backup is retained rather than risking active
// data.
func (s *Store) InstallActiveSnapshot(ctx context.Context, r io.Reader, expected SnapshotExpectation, limits SnapshotLimits) (SnapshotInfo, error) {
	return s.installActiveSnapshot(ctx, r, expected, limits, nil)
}

func (s *Store) installActiveSnapshot(ctx context.Context, r io.Reader, expected SnapshotExpectation, limits SnapshotLimits, hook func(activeSnapshotStage)) (info SnapshotInfo, err error) {
	if s == nil || s.storeState == nil || s.borrowed || s.namespaceID != "" {
		return info, errors.New("active placement snapshot requires one open root store")
	}
	if r == nil || s.cfg.Path == "" {
		return info, errors.New("active placement snapshot requires a reader and store path")
	}
	if err = s.beginOperation(ctx); err != nil {
		return info, err
	}
	open := s.db != nil
	sequenced := s.commit != nil
	currentIdentity := s.StorageIdentity()
	mutationEpoch := s.mutationEpoch.Load()
	s.endOperation()
	if !open {
		return info, ErrStoreClosed
	}
	if !sequenced {
		return info, ErrActiveSnapshotUnsequenced
	}
	sourceIdentity, localIdentity, err := snapshotExpectationIdentities(expected)
	if err != nil {
		return info, err
	}
	limits, err = explicitSnapshotLimits(limits)
	if err != nil {
		return info, err
	}
	if currentIdentity != localIdentity {
		return info, fmt.Errorf("%w: store %q expected local %q", ErrSnapshotIdentity, currentIdentity, localIdentity)
	}
	activePath := s.cfg.Path
	parent := filepath.Dir(activePath)
	if err = validateSnapshotParent(parent); err != nil {
		return info, err
	}
	activeBefore, err := os.Lstat(activePath)
	if err != nil {
		return info, err
	}
	if activeBefore.Mode()&os.ModeSymlink != 0 || !activeBefore.Mode().IsRegular() {
		return info, errors.New("active placement snapshot target must be a regular non-symlink file")
	}
	candidatePath, err := activeSnapshotSibling(parent, ".placement-active-candidate-")
	if err != nil {
		return info, err
	}
	var candidateInfo os.FileInfo
	defer func() {
		if candidatePath == "" || candidateInfo == nil {
			return
		}
		if removeErr := removeActiveSnapshot(candidatePath, candidateInfo); removeErr != nil {
			err = errors.Join(err, removeErr)
		}
	}()
	info, err = InstallSnapshot(ctx, r, candidatePath, expected, limits)
	if info.publishedFile != nil {
		candidateInfo = info.publishedFile
	}
	// InstallSnapshot.Published describes only its private candidate link. The
	// active-path contract below may report it only after a successful swap,
	// including on an InstallSnapshot error after its hard-link publication.
	info.Published = false
	info.Durable = false
	if err != nil {
		return info, err
	}
	currentCandidate, statErr := os.Lstat(candidatePath)
	if statErr != nil {
		return info, statErr
	}
	if candidateInfo != nil && !os.SameFile(candidateInfo, currentCandidate) {
		return info, errors.New("active candidate path changed after installation")
	}
	candidateInfo = currentCandidate
	if candidateInfo.Mode()&os.ModeSymlink != 0 || !candidateInfo.Mode().IsRegular() || candidateInfo.Mode().Perm() != 0600 {
		return info, errors.New("active candidate must be a private regular file")
	}
	if err = s.beginExclusive(ctx); err != nil {
		return info, err
	}
	defer s.endExclusive()
	if hook != nil {
		hook(activeSnapshotExclusive)
	}
	if err = ctx.Err(); err != nil {
		return info, err
	}
	if current := s.StorageIdentity(); current != localIdentity {
		return info, fmt.Errorf("%w: store changed to %q, expected local %q", ErrSnapshotIdentity, current, localIdentity)
	}
	checked, _, err := inspectSnapshotWithFingerprint(ctx, candidatePath, limits, nil, true)
	if err != nil {
		return info, fmt.Errorf("%w: recheck active candidate: %w", ErrSnapshotIntegrity, err)
	}
	if checked.AppliedSequence != expected.AppliedSequence || checked.StorageIdentity != localIdentity || checked.Records != info.Records || checked.Bytes != info.Bytes {
		return info, fmt.Errorf("%w: active candidate metadata changed before swap", ErrSnapshotIntegrity)
	}
	beforeDigest, err := os.Lstat(candidatePath)
	if err != nil || !os.SameFile(candidateInfo, beforeDigest) {
		if err == nil {
			err = errors.New("active candidate path was replaced before digest")
		}
		return info, err
	}
	digest, err := snapshotFileSHA256(ctx, candidatePath, limits.MaxBytes)
	if err != nil {
		return info, err
	}
	if !strings.EqualFold(digest, info.SHA256) {
		return info, fmt.Errorf("%w: active candidate bytes changed before swap", ErrSnapshotIntegrity)
	}
	afterDigest, err := os.Lstat(candidatePath)
	if err != nil {
		return info, err
	}
	if !os.SameFile(candidateInfo, afterDigest) {
		return info, errors.New("active candidate path was replaced during digest")
	}
	currentSequence, err := s.appliedSequence(ctx)
	if err != nil {
		return info, err
	}
	if currentSequence > checked.AppliedSequence {
		return info, fmt.Errorf("%w: store applied %d candidate applied %d", ErrActiveSnapshotStale, currentSequence, checked.AppliedSequence)
	}
	if s.mutationEpoch.Load() != mutationEpoch {
		return info, fmt.Errorf("%w: local mutation generation advanced during candidate staging", ErrActiveSnapshotChanged)
	}
	activeNow, err := os.Lstat(activePath)
	if err != nil {
		return info, s.poison(err)
	}
	if activeNow.Mode()&os.ModeSymlink != 0 || !activeNow.Mode().IsRegular() || !os.SameFile(activeBefore, activeNow) {
		return info, s.poison(errors.New("active placement snapshot path changed before close"))
	}
	s.identityMu.RLock()
	storedIdentity, identityPinned := s.identity, s.identityPinned
	s.identityMu.RUnlock()
	if storedIdentity != localIdentity {
		return info, fmt.Errorf("%w: stored identity %q expected local %q", ErrSnapshotIdentity, storedIdentity, localIdentity)
	}
	if hook != nil {
		hook(activeSnapshotBeforeClose)
	}
	// Re-check immediately before close. dbFile binds this Store's open bbolt
	// handle to the inode observed when it was opened; if cfg.Path was already
	// naming another database, closing the handle and installing the candidate
	// would silently discard this process's index writes.
	closeCheck, err := os.Lstat(activePath)
	if err == nil && (closeCheck.Mode()&os.ModeSymlink != 0 || !closeCheck.Mode().IsRegular() || !os.SameFile(activeBefore, closeCheck)) {
		err = errors.New("active placement snapshot path changed before close")
	}
	if err == nil && (s.dbFile == nil || !os.SameFile(s.dbFile, closeCheck)) {
		err = errors.New("open placement database does not match the active snapshot path inode")
	}
	if err != nil {
		return info, s.poison(err)
	}
	oldDB := s.db
	if closeErr := oldDB.Close(); closeErr != nil {
		s.db = nil
		s.syncIndex = func() error { return closeErr }
		return info, s.poison(errors.Join(errors.New("close active placement database"), closeErr))
	}
	s.db = nil
	activeAfterClose, err := os.Lstat(activePath)
	if err != nil || activeAfterClose.Mode()&os.ModeSymlink != 0 || !activeAfterClose.Mode().IsRegular() || !os.SameFile(activeBefore, activeAfterClose) {
		if err == nil {
			err = errors.New("active placement snapshot path was replaced while closing")
		}
		return info, s.poison(err)
	}
	backupPath, err := activeSnapshotSibling(parent, ".placement-active-backup-")
	if err != nil {
		return info, s.restoreClosedActiveOrCause(activePath, activeBefore, localIdentity, currentSequence, identityPinned, err)
	}
	if err = os.Link(activePath, backupPath); err != nil {
		return info, s.restoreClosedActiveOrCause(activePath, activeBefore, localIdentity, currentSequence, identityPinned, err)
	}
	backupInfo, err := os.Lstat(backupPath)
	if err != nil || !os.SameFile(activeBefore, backupInfo) {
		if err == nil {
			err = errors.New("active snapshot backup link was replaced")
		}
		return info, s.restoreClosedActiveOrCause(activePath, activeBefore, localIdentity, currentSequence, identityPinned, err)
	}
	if err = os.Rename(candidatePath, activePath); err != nil {
		_ = removeActiveSnapshot(backupPath, backupInfo)
		return info, s.restoreClosedActiveOrCause(activePath, activeBefore, localIdentity, currentSequence, identityPinned, err)
	}
	candidatePath = ""
	replaced := true
	if err = activeSnapshotSyncDir(parent); err != nil {
		return info, s.rollbackActiveSnapshot(activePath, backupPath, backupInfo, replaced, localIdentity, currentSequence, identityPinned, nil, err)
	}
	if hook != nil {
		hook(activeSnapshotAfterReplace)
	}
	replacedInfo, err := os.Lstat(activePath)
	if err != nil {
		return info, s.rollbackActiveSnapshot(activePath, backupPath, backupInfo, replaced, localIdentity, currentSequence, identityPinned, nil, err)
	}
	if replacedInfo.Mode()&os.ModeSymlink != 0 || !replacedInfo.Mode().IsRegular() || !os.SameFile(candidateInfo, replacedInfo) {
		err = errors.New("active candidate inode changed during replacement")
		return info, s.rollbackActiveSnapshot(activePath, backupPath, backupInfo, replaced, localIdentity, currentSequence, identityPinned, nil, err)
	}
	replacedDigest, err := snapshotFileSHA256(ctx, activePath, limits.MaxBytes)
	if err != nil {
		return info, s.rollbackActiveSnapshot(activePath, backupPath, backupInfo, replaced, localIdentity, currentSequence, identityPinned, nil, err)
	}
	if !strings.EqualFold(replacedDigest, info.SHA256) {
		err = fmt.Errorf("%w: active candidate bytes changed during replacement", ErrSnapshotIntegrity)
		return info, s.rollbackActiveSnapshot(activePath, backupPath, backupInfo, replaced, localIdentity, currentSequence, identityPinned, nil, err)
	}
	if hook != nil {
		hook(activeSnapshotBeforeOpen)
	}
	newDB, err := openActiveSnapshotDB(activePath)
	if err != nil {
		return info, s.rollbackActiveSnapshot(activePath, backupPath, backupInfo, replaced, localIdentity, currentSequence, identityPinned, nil, err)
	}
	if err = verifyActiveSnapshotPath(activePath, replacedInfo); err != nil {
		return info, s.rollbackActiveSnapshot(activePath, backupPath, backupInfo, replaced, localIdentity, currentSequence, identityPinned, newDB, err)
	}
	if hook != nil {
		hook(activeSnapshotAfterOpen)
	}
	state, err := s.loadVolumeState(newDB)
	if err == nil {
		var sequence uint64
		sequence, err = appliedSequenceDB(newDB)
		if err == nil && (sequence != checked.AppliedSequence || state.identity != localIdentity) {
			err = fmt.Errorf("%w: reopened candidate applied %d identity %q", ErrSnapshotIntegrity, sequence, state.identity)
		}
	}
	if err != nil {
		return info, s.rollbackActiveSnapshot(activePath, backupPath, backupInfo, replaced, localIdentity, currentSequence, identityPinned, newDB, err)
	}
	// The candidate handle was opened before loadVolumeState. A concurrent or
	// callback-driven rename after that point must not let this process publish
	// a database that is no longer reachable at cfg.Path, nor remove the only
	// hard-link backup of the old database. This final ownership check is the
	// boundary immediately before s.db becomes visible to other operations.
	if err = verifyActiveSnapshotReplacement(activePath, replacedInfo, newDB); err != nil {
		if closeErr := newDB.Close(); closeErr != nil {
			err = errors.Join(err, errors.New("close path-diverged candidate placement database"), closeErr)
		}
		return info, s.poison(err)
	}
	s.db = newDB
	s.dbFile = replacedInfo
	s.syncIndex = newDB.Sync
	s.publishVolumeState(state)
	s.identityMu.Lock()
	s.identityPinned = identityPinned || sourceIdentity != localIdentity
	s.identityMu.Unlock()
	s.indexEpoch++
	s.mutationEpoch.Add(1)
	s.reservationMu.Lock()
	s.reservations = make(map[string]volumeReservation)
	s.pendingVolumes = make(map[string]volumePending)
	s.reservationMu.Unlock()
	info.Published = true
	info.Durable = true
	info.StorageIdentity = localIdentity
	info.SourceStorageIdentity = sourceIdentity
	cleanupErr := removeActiveSnapshot(backupPath, backupInfo)
	if cleanupErr == nil {
		cleanupErr = activeSnapshotSyncDir(parent)
	}
	if cleanupErr != nil {
		return info, fmt.Errorf("%w: %w", ErrActiveSnapshotCleanup, cleanupErr)
	}
	return info, nil
}

func activeSnapshotSibling(parent, prefix string) (string, error) {
	file, err := os.CreateTemp(parent, prefix)
	if err != nil {
		return "", err
	}
	path := file.Name()
	if err = file.Close(); err != nil {
		_ = os.Remove(path)
		return "", err
	}
	if err = os.Remove(path); err != nil {
		return "", err
	}
	return path, nil
}

func removeActiveSnapshot(path string, expected os.FileInfo) error {
	if path == "" || expected == nil {
		return nil
	}
	info, err := os.Lstat(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	if info.Mode()&os.ModeSymlink != 0 || !info.Mode().IsRegular() || !os.SameFile(expected, info) {
		return errors.New("refusing to remove an active snapshot file this operation does not own")
	}
	if err = os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return nil
}

func openActiveSnapshotDB(path string) (*bolt.DB, error) {
	return openPlacementIndex(path)
}

// openPlacementIndex disables bbolt's per-commit data and meta syncs. Root
// stores always call Store.syncIndex (db.Sync) after an applied mutation, and
// snapshot maintenance code calls db.Sync before publishing its image. Keeping
// one explicit filesystem barrier preserves durability while avoiding the two
// internal bbolt fdatasyncs on every committed index update.
func openPlacementIndex(path string) (*bolt.DB, error) {
	return bolt.Open(path, 0600, &bolt.Options{Timeout: time.Second, NoSync: true})
}

func (s *Store) restoreClosedActiveOrCause(path string, expected os.FileInfo, identity string, sequence uint64, pinned bool, cause error) error {
	if err := s.restoreClosedActive(path, expected, identity, sequence, pinned, cause); err != nil {
		return err
	}
	return cause
}

func (s *Store) restoreClosedActive(path string, expected os.FileInfo, identity string, sequence uint64, pinned bool, cause error) error {
	if err := verifyActiveSnapshotPath(path, expected); err != nil {
		return s.poison(errors.Join(cause, err))
	}
	db, err := openActiveSnapshotDB(path)
	if err != nil {
		return s.poison(errors.Join(cause, err))
	}
	if err := verifyActiveSnapshotPath(path, expected); err != nil {
		_ = db.Close()
		return s.poison(errors.Join(cause, err))
	}
	state, err := s.loadVolumeState(db)
	if err == nil && state.identity != identity {
		err = fmt.Errorf("%w: reopened prior identity %q expected %q", ErrSnapshotIdentity, state.identity, identity)
	}
	if err == nil {
		var reopened uint64
		reopened, err = appliedSequenceDB(db)
		if err == nil && reopened != sequence {
			err = fmt.Errorf("%w: reopened prior watermark %d expected %d", ErrSnapshotIntegrity, reopened, sequence)
		}
	}
	if err != nil {
		return s.poison(errors.Join(cause, err, db.Close()))
	}
	s.db = db
	s.dbFile = expected
	s.syncIndex = db.Sync
	s.publishVolumeState(state)
	s.identityMu.Lock()
	s.identityPinned = pinned
	s.identityMu.Unlock()
	return nil
}

func verifyActiveSnapshotPath(path string, expected os.FileInfo) error {
	if expected == nil {
		return errors.New("active placement snapshot ownership is unknown")
	}
	info, err := os.Lstat(path)
	if err != nil {
		return err
	}
	if info.Mode()&os.ModeSymlink != 0 || !info.Mode().IsRegular() || !os.SameFile(expected, info) {
		return errors.New("active placement snapshot path no longer names the expected database inode")
	}
	return nil
}

func verifyActiveSnapshotReplacement(path string, replacedInfo os.FileInfo, db *bolt.DB) error {
	if replacedInfo == nil || db == nil {
		return errors.New("active placement snapshot replacement ownership is unknown")
	}
	activeNow, err := os.Lstat(path)
	if err != nil {
		return fmt.Errorf("active placement snapshot path changed after reopening the candidate: %w", err)
	}
	if activeNow.Mode()&os.ModeSymlink != 0 || !activeNow.Mode().IsRegular() || !os.SameFile(replacedInfo, activeNow) {
		return errors.New("active placement snapshot path no longer names the reopened candidate inode")
	}
	dbInfo, err := os.Stat(db.Path())
	if err != nil {
		return fmt.Errorf("stat reopened active placement database: %w", err)
	}
	if !dbInfo.Mode().IsRegular() || !os.SameFile(dbInfo, activeNow) {
		return errors.New("reopened placement database path does not match the active path inode")
	}
	return nil
}

func (s *Store) rollbackActiveSnapshot(activePath, backupPath string, backupInfo os.FileInfo, replaced bool, identity string, sequence uint64, pinned bool, candidateDB *bolt.DB, cause error) error {
	candidateCloseFailed := false
	if candidateDB != nil {
		if closeErr := candidateDB.Close(); closeErr != nil {
			cause = errors.Join(cause, errors.New("close candidate placement database"), closeErr)
			candidateCloseFailed = true
		}
	}
	if replaced {
		currentBackup, err := os.Lstat(backupPath)
		if err != nil || !os.SameFile(backupInfo, currentBackup) {
			if err == nil {
				err = errors.New("active snapshot rollback backup was replaced")
			}
			return s.poison(errors.Join(cause, err))
		}
		if err := os.Rename(backupPath, activePath); err != nil {
			return s.poison(errors.Join(cause, err))
		}
		backupPath = ""
		if err := utils.SyncDir(filepath.Dir(activePath)); err != nil {
			return s.poison(errors.Join(cause, err))
		}
	} else {
		_ = removeActiveSnapshot(backupPath, backupInfo)
	}
	if err := s.restoreClosedActive(activePath, backupInfo, identity, sequence, pinned, cause); err != nil {
		return err
	}
	if candidateCloseFailed {
		// The old database is open again, but an unclosed candidate handle may
		// still own the replaced inode's mmap. Report failure closed instead of
		// admitting further mutations against uncertain file ownership.
		return s.poison(errors.New("candidate placement database close failed"))
	}
	return cause
}
