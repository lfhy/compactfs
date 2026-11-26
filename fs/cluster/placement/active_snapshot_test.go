package placement

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/backend"
	"github.com/lfhy/compactfs/fs/chunk"
	clusterdata "github.com/lfhy/compactfs/fs/cluster/data"
	bolt "go.etcd.io/bbolt"
)

func activeSnapshotTarget(t *testing.T, top *topology) (*Store, string) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "placement.db")
	store := top.Open(t, path)
	setActiveSnapshotCommitter(t, store)
	t.Cleanup(func() { _ = store.Close() })
	return store, path
}

func setActiveSnapshotCommitter(t *testing.T, store *Store) {
	t.Helper()
	sequence, err := store.AppliedSequence(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	var mu sync.Mutex
	store.SetCommitter(func(ctx context.Context, prepare func(context.Context, uint64) ([]byte, error)) error {
		mu.Lock()
		defer mu.Unlock()
		current, err := store.appliedSequence(ctx)
		if err != nil {
			return err
		}
		if current > sequence {
			sequence = current
		}
		sequence++
		payload, err := prepare(ctx, sequence)
		if err != nil {
			return err
		}
		return store.Apply(ctx, sequence, payload)
	})
}

func activeSnapshotScope(t *testing.T, store *Store, namespace string) *Store {
	t.Helper()
	view, err := store.Scope(namespace)
	if err != nil {
		t.Fatal(err)
	}
	return view
}

func activeSnapshotExpectation(t *testing.T, store *Store, fixture snapshotInstallFixture, source bool) SnapshotExpectation {
	t.Helper()
	expect := SnapshotExpectation{
		AppliedSequence: fixture.expect.AppliedSequence,
		StorageIdentity: store.StorageIdentity(),
	}
	if source {
		expect.SourceStorageIdentity = fixture.expect.StorageIdentity
	}
	digest := sha256.Sum256(fixture.image)
	expect.Bytes = int64(len(fixture.image))
	expect.SHA256 = hex.EncodeToString(digest[:])
	return expect
}

func assertNoActiveSnapshotFiles(t *testing.T, directory string) {
	t.Helper()
	entries, err := os.ReadDir(directory)
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range entries {
		if strings.HasPrefix(entry.Name(), ".placement-active-candidate-") || strings.HasPrefix(entry.Name(), ".placement-active-backup-") {
			t.Fatalf("active replacement left private file %q", entry.Name())
		}
	}
}

func activeCandidatePath(t *testing.T, directory string) string {
	t.Helper()
	entries, err := os.ReadDir(directory)
	if err != nil {
		t.Fatal(err)
	}
	var found string
	for _, entry := range entries {
		if strings.HasPrefix(entry.Name(), ".placement-active-candidate-") {
			if found != "" {
				t.Fatalf("multiple active candidates in %s", directory)
			}
			found = filepath.Join(directory, entry.Name())
		}
	}
	if found == "" {
		t.Fatal("active candidate not found")
	}
	return found
}

func activeBackupPaths(t *testing.T, directory string) []string {
	t.Helper()
	entries, err := os.ReadDir(directory)
	if err != nil {
		t.Fatal(err)
	}
	var found []string
	for _, entry := range entries {
		if strings.HasPrefix(entry.Name(), ".placement-active-backup-") {
			found = append(found, filepath.Join(directory, entry.Name()))
		}
	}
	return found
}

func TestActiveSnapshotRebasesPinsAndPersists(t *testing.T) {
	ctx := context.Background()
	fixture := newSnapshotInstallFixture(t)
	target, path := activeSnapshotTarget(t, fixture.top)
	oldPayload := []byte("old active snapshot state")
	if err := target.Put(ctx, "old", bytes.NewReader(oldPayload), int64(len(oldPayload))); err != nil {
		t.Fatal(err)
	}
	localIdentity := target.StorageIdentity()
	expect := activeSnapshotExpectation(t, target, fixture, true)
	info, err := target.InstallActiveSnapshot(ctx, bytes.NewReader(fixture.image), expect, participantLimits())
	if err != nil {
		t.Fatal(err)
	}
	if !info.Published || !info.Durable || info.AppliedSequence != fixture.expect.AppliedSequence || info.Records != fixture.records ||
		info.StorageIdentity != localIdentity || info.SourceStorageIdentity != fixture.expect.StorageIdentity {
		t.Fatalf("active install info=%+v", info)
	}
	if !target.db.NoSync {
		t.Fatal("active snapshot reopened with bbolt implicit sync; explicit index barrier would be duplicated")
	}
	if _, err := target.Stat(ctx, "old"); !errors.Is(err, backend.ErrNotFound) {
		t.Fatalf("old active index survived replacement: %v", err)
	}
	view, err := target.Scope(fixture.namespace)
	if err != nil {
		t.Fatal(err)
	}
	if got := readObject(t, view, fixture.key); !bytes.Equal(got, fixture.payload) {
		t.Fatal("rebased active snapshot cannot read its object")
	}
	if err := target.WalkRecords(ctx, func(string, Record) error { return nil }); err != nil {
		t.Fatalf("active snapshot records: %v", err)
	}
	mutation, err := json.Marshal(indexMutation{Version: 1, Init: true, Identity: fixture.expect.StorageIdentity})
	if err != nil {
		t.Fatal(err)
	}
	if err := target.Apply(ctx, fixture.expect.AppliedSequence+1, mutation); err != nil {
		t.Fatal(err)
	}
	if got := target.StorageIdentity(); got != localIdentity {
		t.Fatalf("source-authored tail replaced pinned local identity: %q want %q", got, localIdentity)
	}
	if err := target.Close(); err != nil {
		t.Fatal(err)
	}
	assertNoActiveSnapshotFiles(t, filepath.Dir(path))
	reopened := fixture.top.Open(t, path)
	defer reopened.Close()
	if !reopened.db.NoSync {
		t.Fatal("restart disabled the explicit placement durability barrier")
	}
	if got := reopened.StorageIdentity(); got != localIdentity {
		t.Fatalf("restart identity=%q want %q", got, localIdentity)
	}
	if sequence, err := reopened.AppliedSequence(ctx); err != nil || sequence != fixture.expect.AppliedSequence+1 {
		t.Fatalf("restart sequence=%d err=%v", sequence, err)
	}
	if got := readObject(t, activeSnapshotScope(t, reopened, fixture.namespace), fixture.key); !bytes.Equal(got, fixture.payload) {
		t.Fatal("restart lost active snapshot object")
	}
}

func TestActiveSnapshotRejectsMismatchAndStaleCandidate(t *testing.T) {
	fixture := newSnapshotInstallFixture(t)
	t.Run("wrong digest", func(t *testing.T) {
		ctx := context.Background()
		target, _ := activeSnapshotTarget(t, fixture.top)
		old := []byte("unchanged old index")
		if err := target.Put(ctx, "old", bytes.NewReader(old), int64(len(old))); err != nil {
			t.Fatal(err)
		}
		expect := activeSnapshotExpectation(t, target, fixture, true)
		expect.SHA256 = strings.Repeat("0", 64)
		if _, err := target.InstallActiveSnapshot(ctx, bytes.NewReader(fixture.image), expect, participantLimits()); err == nil {
			t.Fatal("wrong digest installed")
		}
		if got := readObject(t, target, "old"); !bytes.Equal(got, old) {
			t.Fatal("wrong digest changed active bytes")
		}
		assertNoActiveSnapshotFiles(t, filepath.Dir(target.cfg.Path))
	})
	t.Run("tampered candidate", func(t *testing.T) {
		ctx := context.Background()
		target, path := activeSnapshotTarget(t, fixture.top)
		old := []byte("candidate recheck must preserve old")
		if err := target.Put(ctx, "old", bytes.NewReader(old), int64(len(old))); err != nil {
			t.Fatal(err)
		}
		expect := activeSnapshotExpectation(t, target, fixture, true)
		_, err := target.installActiveSnapshot(ctx, bytes.NewReader(fixture.image), expect, participantLimits(), func(stage activeSnapshotStage) {
			if stage != activeSnapshotExclusive {
				return
			}
			candidate := activeCandidatePath(t, filepath.Dir(path))
			if writeErr := os.WriteFile(candidate, []byte("not a bbolt image"), 0600); writeErr != nil {
				t.Fatal(writeErr)
			}
		})
		if !errors.Is(err, ErrSnapshotIntegrity) {
			t.Fatalf("tampered candidate: %v", err)
		}
		if got := readObject(t, target, "old"); !bytes.Equal(got, old) {
			t.Fatal("tampered candidate changed active index")
		}
		assertNoActiveSnapshotFiles(t, filepath.Dir(path))
	})
	t.Run("candidate behind active watermark", func(t *testing.T) {
		ctx := context.Background()
		target, _ := activeSnapshotTarget(t, fixture.top)
		old := []byte("newer active index")
		if err := target.Put(ctx, "old", bytes.NewReader(old), int64(len(old))); err != nil {
			t.Fatal(err)
		}
		identity := target.StorageIdentity()
		mutation, err := json.Marshal(indexMutation{Version: 1, Init: true, Identity: identity})
		if err != nil {
			t.Fatal(err)
		}
		newer := fixture.expect.AppliedSequence + 7
		if err := target.Apply(ctx, newer, mutation); err != nil {
			t.Fatal(err)
		}
		expect := activeSnapshotExpectation(t, target, fixture, true)
		if _, err := target.InstallActiveSnapshot(ctx, bytes.NewReader(fixture.image), expect, participantLimits()); !errors.Is(err, ErrActiveSnapshotStale) {
			t.Fatalf("stale candidate: %v", err)
		}
		if got := readObject(t, target, "old"); !bytes.Equal(got, old) {
			t.Fatal("stale candidate changed active index")
		}
		if sequence, err := target.AppliedSequence(ctx); err != nil || sequence != newer {
			t.Fatalf("stale candidate watermark=%d err=%v", sequence, err)
		}
	})
}

func closeActiveDescriptor(t *testing.T, path string) {
	t.Helper()
	entries, err := os.ReadDir("/proc/self/fd")
	if err != nil {
		t.Skipf("file descriptor table unavailable: %v", err)
	}
	found := 0
	for _, entry := range entries {
		fd, err := strconv.Atoi(entry.Name())
		if err != nil {
			continue
		}
		target, err := os.Readlink(filepath.Join("/proc/self/fd", entry.Name()))
		if err != nil || target != path {
			continue
		}
		if err := syscall.Close(fd); err != nil {
			t.Fatalf("close active descriptor: %v", err)
		}
		found++
	}
	if found != 1 {
		t.Fatalf("found %d descriptors for active path %s", found, path)
	}
}

func TestActiveSnapshotCloseFailureFailsClosedAndRestartUsesOldFile(t *testing.T) {
	ctx := context.Background()
	fixture := newSnapshotInstallFixture(t)
	target, path := activeSnapshotTarget(t, fixture.top)
	old := []byte("old file survives close failure")
	if err := target.Put(ctx, "old", bytes.NewReader(old), int64(len(old))); err != nil {
		t.Fatal(err)
	}
	expect := activeSnapshotExpectation(t, target, fixture, true)
	_, err := target.installActiveSnapshot(ctx, bytes.NewReader(fixture.image), expect, participantLimits(), func(stage activeSnapshotStage) {
		if stage == activeSnapshotBeforeClose {
			closeActiveDescriptor(t, path)
		}
	})
	if !errors.Is(err, ErrStoreUnavailable) {
		t.Fatalf("close failure: %v", err)
	}
	if _, err := target.Get(ctx, "old"); !errors.Is(err, ErrStoreUnavailable) {
		t.Fatalf("store did not fail closed: %v", err)
	}
	if err := target.Close(); err != nil {
		t.Fatalf("close poisoned store: %v", err)
	}
	assertNoActiveSnapshotFiles(t, filepath.Dir(path))
	reopened := fixture.top.Open(t, path)
	defer reopened.Close()
	if got := readObject(t, reopened, "old"); !bytes.Equal(got, old) {
		t.Fatal("restart did not preserve the old database")
	}
	if sequence, err := reopened.AppliedSequence(ctx); err != nil || sequence != 2 {
		t.Fatalf("close failure advanced watermark=%d err=%v", sequence, err)
	}
}

func TestActiveSnapshotOpenFailureRollsBack(t *testing.T) {
	ctx := context.Background()
	fixture := newSnapshotInstallFixture(t)
	target, path := activeSnapshotTarget(t, fixture.top)
	old := []byte("rollback must restore this index")
	if err := target.Put(ctx, "old", bytes.NewReader(old), int64(len(old))); err != nil {
		t.Fatal(err)
	}
	expect := activeSnapshotExpectation(t, target, fixture, true)
	_, err := target.installActiveSnapshot(ctx, bytes.NewReader(fixture.image), expect, participantLimits(), func(stage activeSnapshotStage) {
		if stage == activeSnapshotBeforeOpen {
			if writeErr := os.WriteFile(path, []byte("torn candidate"), 0600); writeErr != nil {
				t.Fatal(writeErr)
			}
		}
	})
	if err == nil {
		t.Fatal("corrupt replacement unexpectedly succeeded")
	}
	if errors.Is(err, ErrStoreUnavailable) {
		t.Fatalf("recoverable replacement poisoned the store: %v", err)
	}
	if got := readObject(t, target, "old"); !bytes.Equal(got, old) {
		t.Fatal("rollback did not restore old bytes")
	}
	assertNoActiveSnapshotFiles(t, filepath.Dir(path))
	if err := target.Close(); err != nil {
		t.Fatal(err)
	}
	reopened := fixture.top.Open(t, path)
	defer reopened.Close()
	if got := readObject(t, reopened, "old"); !bytes.Equal(got, old) {
		t.Fatal("rollback did not persist old database")
	}
}

func TestActiveSnapshotAfterOpenPathReplacementFailsClosed(t *testing.T) {
	ctx := context.Background()
	fixture := newSnapshotInstallFixture(t)
	target, path := activeSnapshotTarget(t, fixture.top)
	old := []byte("the unique old database must survive path divergence")
	if err := target.Put(ctx, "old", bytes.NewReader(old), int64(len(old))); err != nil {
		t.Fatal(err)
	}
	expect := activeSnapshotExpectation(t, target, fixture, true)
	displaced := path + ".displaced-candidate"
	info, err := target.installActiveSnapshot(ctx, bytes.NewReader(fixture.image), expect, participantLimits(), func(stage activeSnapshotStage) {
		if stage != activeSnapshotAfterOpen {
			return
		}
		if renameErr := os.Rename(path, displaced); renameErr != nil {
			t.Fatal(renameErr)
		}
	})
	if !errors.Is(err, ErrStoreUnavailable) {
		t.Fatalf("candidate path replacement: %v", err)
	}
	if info.Published || info.Durable {
		t.Fatalf("path-diverged candidate reported published=%v durable=%v", info.Published, info.Durable)
	}
	if _, err := target.Get(ctx, "old"); !errors.Is(err, ErrStoreUnavailable) {
		t.Fatalf("path-diverged replacement did not fail closed: %v", err)
	}
	backups := activeBackupPaths(t, filepath.Dir(path))
	if len(backups) != 1 {
		t.Fatalf("unique old-database backup count=%d paths=%v", len(backups), backups)
	}
	if _, err := os.Lstat(path); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("fail-closed replacement changed the foreign active path: %v", err)
	}
	if _, err := os.Lstat(displaced); err != nil {
		t.Fatalf("displaced candidate is not preserved: %v", err)
	}
	if err := target.Close(); err != nil {
		t.Fatalf("close failed-closed store: %v", err)
	}
	oldDB := fixture.top.Open(t, backups[0])
	defer oldDB.Close()
	if got := readObject(t, oldDB, "old"); !bytes.Equal(got, old) {
		t.Fatal("the preserved backup is not the old database")
	}
}

func TestActiveSnapshotCleanupFailurePreservesNewActiveData(t *testing.T) {
	ctx := context.Background()
	fixture := newSnapshotInstallFixture(t)
	target, path := activeSnapshotTarget(t, fixture.top)
	old := []byte("old database retained outside the cleanup path")
	if err := target.Put(ctx, "old", bytes.NewReader(old), int64(len(old))); err != nil {
		t.Fatal(err)
	}
	expect := activeSnapshotExpectation(t, target, fixture, true)
	var keptBackup string
	info, err := target.installActiveSnapshot(ctx, bytes.NewReader(fixture.image), expect, participantLimits(), func(stage activeSnapshotStage) {
		if stage != activeSnapshotAfterOpen {
			return
		}
		backups := activeBackupPaths(t, filepath.Dir(path))
		if len(backups) != 1 {
			t.Fatalf("backup count=%d paths=%v", len(backups), backups)
		}
		keptBackup = backups[0] + ".kept"
		if renameErr := os.Rename(backups[0], keptBackup); renameErr != nil {
			t.Fatal(renameErr)
		}
		if mkdirErr := os.Mkdir(backups[0], 0700); mkdirErr != nil {
			t.Fatal(mkdirErr)
		}
	})
	if !errors.Is(err, ErrActiveSnapshotCleanup) {
		t.Fatalf("cleanup failure: %v", err)
	}
	if !info.Published || !info.Durable {
		t.Fatalf("durable active replacement reported published=%v durable=%v", info.Published, info.Durable)
	}
	view := activeSnapshotScope(t, target, fixture.namespace)
	if got := readObject(t, view, fixture.key); !bytes.Equal(got, fixture.payload) {
		t.Fatal("cleanup failure damaged the new active database")
	}
	if _, err := target.Stat(ctx, "old"); !errors.Is(err, backend.ErrNotFound) {
		t.Fatalf("cleanup failure reverted the active database: %v", err)
	}
	if _, err := os.Lstat(keptBackup); err != nil {
		t.Fatalf("cleanup failure lost the old database: %v", err)
	}
}

func TestActiveSnapshotCleanupSyncFailurePreservesNewActiveData(t *testing.T) {
	ctx := context.Background()
	fixture := newSnapshotInstallFixture(t)
	target, _ := activeSnapshotTarget(t, fixture.top)
	old := []byte("old database before cleanup directory sync")
	if err := target.Put(ctx, "old", bytes.NewReader(old), int64(len(old))); err != nil {
		t.Fatal(err)
	}
	expect := activeSnapshotExpectation(t, target, fixture, true)
	syncFailure := errors.New("injected cleanup directory sync failure")
	originalSyncDir := activeSnapshotSyncDir
	var calls atomic.Int32
	activeSnapshotSyncDir = func(name string) error {
		if calls.Add(1) == 2 {
			return syncFailure
		}
		return originalSyncDir(name)
	}
	defer func() { activeSnapshotSyncDir = originalSyncDir }()
	info, err := target.InstallActiveSnapshot(ctx, bytes.NewReader(fixture.image), expect, participantLimits())
	if !errors.Is(err, syncFailure) || !errors.Is(err, ErrActiveSnapshotCleanup) {
		t.Fatalf("cleanup sync failure: %v", err)
	}
	if calls.Load() != 2 {
		t.Fatalf("directory sync calls=%d want 2", calls.Load())
	}
	if !info.Published || !info.Durable {
		t.Fatalf("durable active replacement reported published=%v durable=%v", info.Published, info.Durable)
	}
	view := activeSnapshotScope(t, target, fixture.namespace)
	if got := readObject(t, view, fixture.key); !bytes.Equal(got, fixture.payload) {
		t.Fatal("cleanup sync failure damaged the new active database")
	}
	if _, err := target.Stat(ctx, "old"); !errors.Is(err, backend.ErrNotFound) {
		t.Fatalf("cleanup sync failure reverted the active database: %v", err)
	}
}

func TestActiveSnapshotRejectsAndRecoversOperations(t *testing.T) {
	ctx := context.Background()
	fixture := newSnapshotInstallFixture(t)
	target, _ := activeSnapshotTarget(t, fixture.top)
	view := activeSnapshotScope(t, target, fixture.namespace)
	newPayload := []byte("concurrent put after active swap")
	newDescriptor, err := clusterdata.NewScopedDescriptor(fixture.namespace, chunk.Hash(newPayload), int64(len(newPayload)), "raw", newPayload)
	if err != nil {
		t.Fatal(err)
	}
	planPayload := []byte("stale prepared plan")
	planDescriptor, err := clusterdata.NewScopedDescriptor(fixture.namespace, chunk.Hash(planPayload), int64(len(planPayload)), "raw", planPayload)
	if err != nil {
		t.Fatal(err)
	}
	stalePlan, err := view.Prepare(ctx, "stale-plan", planDescriptor)
	if err != nil {
		t.Fatal(err)
	}
	receipts := uploadVolumePlan(t, fixture.top, stalePlan, planPayload)
	expect := activeSnapshotExpectation(t, target, fixture, true)
	entered := make(chan struct{})
	release := make(chan struct{})
	swapDone := make(chan struct{})
	var swapInfo SnapshotInfo
	var swapErr error
	go func() {
		defer close(swapDone)
		swapInfo, swapErr = target.installActiveSnapshot(ctx, bytes.NewReader(fixture.image), expect, participantLimits(), func(stage activeSnapshotStage) {
			if stage == activeSnapshotExclusive {
				close(entered)
				<-release
			}
		})
	}()
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("active replacement did not acquire its exclusive gate")
	}
	if err := view.Put(ctx, "concurrent", bytes.NewReader(newPayload), int64(len(newPayload))); !errors.Is(err, ErrActiveSnapshotBusy) {
		t.Fatalf("put during replacement=%v", err)
	}
	if _, err := view.Get(ctx, fixture.key); !errors.Is(err, ErrActiveSnapshotBusy) {
		t.Fatalf("get during replacement=%v", err)
	}
	if _, err := view.List(ctx, ""); !errors.Is(err, ErrActiveSnapshotBusy) {
		t.Fatalf("list during replacement=%v", err)
	}
	if err := view.Delete(ctx, "missing"); !errors.Is(err, ErrActiveSnapshotBusy) {
		t.Fatalf("delete during replacement=%v", err)
	}
	if _, err := view.Prepare(ctx, "fresh-plan", newDescriptor); !errors.Is(err, ErrActiveSnapshotBusy) {
		t.Fatalf("prepare during replacement=%v", err)
	}
	if _, err := view.Publish(ctx, stalePlan, receipts); !errors.Is(err, ErrActiveSnapshotBusy) {
		t.Fatalf("publish during replacement=%v", err)
	}
	mutation, err := json.Marshal(indexMutation{Version: 1, Init: true, Identity: expect.StorageIdentity})
	if err != nil {
		t.Fatal(err)
	}
	if err := target.Apply(ctx, fixture.expect.AppliedSequence+1, mutation); !errors.Is(err, ErrActiveSnapshotBusy) {
		t.Fatalf("apply during replacement=%v", err)
	}
	checkFailure := errors.New("maintenance check stopped concurrent replacement")
	if _, err := target.Repair(ctx, MaintenanceOptions{
		VerifyReceipt: func(clusterdata.Receipt) error { return nil },
		Check:         func(context.Context) error { return checkFailure },
	}); !errors.Is(err, ErrActiveSnapshotBusy) {
		t.Fatalf("maintenance during replacement=%v", err)
	}
	close(release)
	select {
	case <-swapDone:
	case <-time.After(10 * time.Second):
		t.Fatal("active replacement did not finish")
	}
	if swapErr != nil {
		t.Fatalf("active replacement: %v", swapErr)
	}
	if !swapInfo.Published || !swapInfo.Durable {
		t.Fatalf("active replacement info=%+v", swapInfo)
	}
	if err := view.Put(ctx, "concurrent", bytes.NewReader(newPayload), int64(len(newPayload))); err != nil {
		t.Fatalf("put after replacement: %v", err)
	}
	if got := readObject(t, view, fixture.key); !bytes.Equal(got, fixture.payload) {
		t.Fatal("get after replacement changed bytes")
	}
	if _, err := view.List(ctx, ""); err != nil {
		t.Fatalf("list after replacement: %v", err)
	}
	if err := view.Delete(ctx, "missing"); !errors.Is(err, backend.ErrNotFound) {
		t.Fatalf("delete after replacement=%v", err)
	}
	freshPlan, err := view.Prepare(ctx, "fresh-plan", newDescriptor)
	if err != nil {
		t.Fatalf("prepare after replacement: %v", err)
	}
	view.ReleasePrepared(freshPlan)
	if _, err := view.Publish(ctx, stalePlan, receipts); !errors.Is(err, ErrPlacementChanged) {
		t.Fatalf("stale plan publish after replacement=%v", err)
	}
	if err := target.Apply(ctx, fixture.expect.AppliedSequence+1, mutation); err != nil {
		t.Fatalf("apply after replacement: %v", err)
	}
	if _, err := target.Repair(ctx, MaintenanceOptions{
		VerifyReceipt: func(clusterdata.Receipt) error { return nil },
		Check:         func(context.Context) error { return checkFailure },
	}); !errors.Is(err, checkFailure) {
		t.Fatalf("maintenance after replacement=%v", err)
	}
}

func activeSnapshotReplacementPending(store *Store) bool {
	return store.operationMu.replacementInProgress()
}

func TestActiveSnapshotCommitCallbackDoesNotDeadlock(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	fixture := newSnapshotInstallFixture(t)
	target, _ := activeSnapshotTarget(t, fixture.top)
	view := activeSnapshotScope(t, target, fixture.namespace)
	prepared := make(chan struct{})
	apply := make(chan struct{})
	var sequence atomic.Uint64
	target.SetCommitter(func(ctx context.Context, prepare func(context.Context, uint64) ([]byte, error)) error {
		next := sequence.Add(1)
		payload, err := prepare(ctx, next)
		if err != nil {
			return err
		}
		var mutation indexMutation
		if err := json.Unmarshal(payload, &mutation); err != nil {
			return err
		}
		if mutation.Record != nil {
			close(prepared)
			select {
			case <-apply:
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		return target.Apply(ctx, next, payload)
	})
	inflight := []byte("in-flight put survives the authority callback")
	commitDone := make(chan error, 1)
	go func() {
		commitDone <- view.Put(ctx, "in-flight", bytes.NewReader(inflight), int64(len(inflight)))
	}()
	select {
	case <-prepared:
	case <-time.After(5 * time.Second):
		t.Fatal("commit callback did not prepare its authority mutation")
	}
	expect := activeSnapshotExpectation(t, target, fixture, true)
	swapDone := make(chan error, 1)
	go func() {
		_, err := target.installActiveSnapshot(ctx, bytes.NewReader(fixture.image), expect, participantLimits(), nil)
		swapDone <- err
	}()
	deadline := time.Now().Add(5 * time.Second)
	for !activeSnapshotReplacementPending(target) {
		if time.Now().After(deadline) {
			t.Fatal("active replacement did not publish writer intent")
		}
		time.Sleep(time.Millisecond)
	}
	close(apply)
	select {
	case err := <-commitDone:
		if err != nil {
			t.Fatalf("in-flight Put: %v", err)
		}
	case <-ctx.Done():
		t.Fatal("in-flight Put deadlocked behind the replacement writer")
	}
	select {
	case err := <-swapDone:
		if !errors.Is(err, ErrActiveSnapshotChanged) {
			t.Fatalf("active replacement during in-flight mutation=%v", err)
		}
	case <-ctx.Done():
		t.Fatalf("active replacement did not finish after in-flight Put: %v", ctx.Err())
	}
	if sequence, err := target.AppliedSequence(ctx); err != nil || sequence != 2 {
		t.Fatalf("active sequence=%d err=%v", sequence, err)
	}
	if got := readObject(t, view, "in-flight"); !bytes.Equal(got, inflight) {
		t.Fatal("in-flight mutation was lost after rejected replacement")
	}
}

func TestActiveSnapshotRequiresSequencedCommitter(t *testing.T) {
	ctx := context.Background()
	fixture := newSnapshotInstallFixture(t)
	path := filepath.Join(t.TempDir(), "placement.db")
	target := fixture.top.Open(t, path)
	defer target.Close()
	old := []byte("store without an authority committer")
	if err := target.Put(ctx, "old", bytes.NewReader(old), int64(len(old))); err != nil {
		t.Fatal(err)
	}
	expect := activeSnapshotExpectation(t, target, fixture, true)
	if _, err := target.InstallActiveSnapshot(ctx, bytes.NewReader(fixture.image), expect, participantLimits()); !errors.Is(err, ErrActiveSnapshotUnsequenced) {
		t.Fatalf("unsequenced active snapshot: %v", err)
	}
	if got := readObject(t, target, "old"); !bytes.Equal(got, old) {
		t.Fatal("rejected unsequenced replacement changed the active index")
	}
	assertNoActiveSnapshotFiles(t, filepath.Dir(path))
}

func TestActiveSnapshotPathDivergenceFailsClosed(t *testing.T) {
	ctx := context.Background()
	fixture := newSnapshotInstallFixture(t)
	target, path := activeSnapshotTarget(t, fixture.top)
	old := []byte("open handle must remain bound to its path inode")
	if err := target.Put(ctx, "old", bytes.NewReader(old), int64(len(old))); err != nil {
		t.Fatal(err)
	}
	moved := path + ".moved"
	if err := os.Rename(path, moved); err != nil {
		t.Fatal(err)
	}
	foreign := []byte("foreign index occupying the configured path")
	if err := os.WriteFile(path, foreign, 0600); err != nil {
		t.Fatal(err)
	}
	expect := activeSnapshotExpectation(t, target, fixture, true)
	if _, err := target.InstallActiveSnapshot(ctx, bytes.NewReader(fixture.image), expect, participantLimits()); !errors.Is(err, ErrStoreUnavailable) {
		t.Fatalf("path divergence: %v", err)
	}
	if _, err := target.Get(ctx, "old"); !errors.Is(err, ErrStoreUnavailable) {
		t.Fatalf("path divergence did not fail closed: %v", err)
	}
	if got, err := os.ReadFile(path); err != nil || !bytes.Equal(got, foreign) {
		t.Fatalf("foreign path bytes=%q err=%v", got, err)
	}
	assertNoActiveSnapshotFiles(t, filepath.Dir(path))
	if err := target.Close(); err != nil {
		t.Fatal(err)
	}
	reopened := fixture.top.Open(t, moved)
	defer reopened.Close()
	if got := readObject(t, reopened, "old"); !bytes.Equal(got, old) {
		t.Fatal("poisoned replacement lost the handle's original database")
	}
}

func TestActiveSnapshotCandidateCloseFailureFailsClosed(t *testing.T) {
	ctx := context.Background()
	fixture := newSnapshotInstallFixture(t)
	target, path := activeSnapshotTarget(t, fixture.top)
	old := []byte("old index survives candidate close failure")
	if err := target.Put(ctx, "old", bytes.NewReader(old), int64(len(old))); err != nil {
		t.Fatal(err)
	}
	expect := activeSnapshotExpectation(t, target, fixture, true)
	_, err := target.installActiveSnapshot(ctx, bytes.NewReader(fixture.image), expect, participantLimits(), func(stage activeSnapshotStage) {
		switch stage {
		case activeSnapshotBeforeOpen:
			db, openErr := bolt.Open(path, 0600, &bolt.Options{Timeout: time.Second})
			if openErr != nil {
				t.Fatal(openErr)
			}
			var sequence [8]byte
			binary.BigEndian.PutUint64(sequence[:], fixture.expect.AppliedSequence+1)
			if updateErr := db.Update(func(tx *bolt.Tx) error {
				return tx.Bucket(formatBucket).Put([]byte("authority-sequence"), sequence[:])
			}); updateErr != nil {
				t.Fatal(updateErr)
			}
			if closeErr := db.Close(); closeErr != nil {
				t.Fatal(closeErr)
			}
		case activeSnapshotAfterOpen:
			closeActiveDescriptor(t, path)
		}
	})
	if !errors.Is(err, ErrStoreUnavailable) {
		t.Fatalf("candidate close failure: %v", err)
	}
	if _, err := target.Get(ctx, "old"); !errors.Is(err, ErrStoreUnavailable) {
		t.Fatalf("candidate close failure did not fail closed: %v", err)
	}
	if err := target.Close(); err != nil {
		t.Fatal(err)
	}
	assertNoActiveSnapshotFiles(t, filepath.Dir(path))
	reopened := fixture.top.Open(t, path)
	defer reopened.Close()
	if got := readObject(t, reopened, "old"); !bytes.Equal(got, old) {
		t.Fatal("candidate close failure did not restore the old database")
	}
}

func activeSnapshotSelfImage(t *testing.T, store *Store) ([]byte, SnapshotExpectation) {
	t.Helper()
	ctx := context.Background()
	var image bytes.Buffer
	if err := store.Snapshot(ctx, &image); err != nil {
		t.Fatal(err)
	}
	sequence, err := store.AppliedSequence(ctx)
	if err != nil {
		t.Fatal(err)
	}
	digest := sha256.Sum256(image.Bytes())
	return image.Bytes(), SnapshotExpectation{
		AppliedSequence: sequence,
		StorageIdentity: store.StorageIdentity(),
		Bytes:           int64(image.Len()),
		SHA256:          hex.EncodeToString(digest[:]),
	}
}

// queuedReplacementCommit simulates the production Authority: the committer
// pauses before the first GC/maintenance mutation until an active replacement
// writer is queued, then applies synchronously from a context that carries no
// placement operation session.
type queuedReplacementCommit struct {
	entered chan struct{}
	release chan struct{}
	once    sync.Once
}

func newQueuedReplacementCommit() *queuedReplacementCommit {
	return &queuedReplacementCommit{entered: make(chan struct{}), release: make(chan struct{})}
}

func (q *queuedReplacementCommit) install(t *testing.T, store *Store) {
	t.Helper()
	sequence, err := store.AppliedSequence(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	var mu sync.Mutex
	store.SetCommitter(func(ctx context.Context, prepare func(context.Context, uint64) ([]byte, error)) error {
		q.once.Do(func() { close(q.entered) })
		select {
		case <-q.release:
		case <-ctx.Done():
			return ctx.Err()
		}
		mu.Lock()
		defer mu.Unlock()
		current, err := store.appliedSequence(ctx)
		if err != nil {
			return err
		}
		if current > sequence {
			sequence = current
		}
		sequence++
		payload, err := prepare(ctx, sequence)
		if err != nil {
			return err
		}
		// The Raft apply callback never carries the caller's placement
		// operation session; admission must come from the in-flight commit
		// counter bracketed by commitPrepare.
		return store.Apply(context.Background(), sequence, payload)
	})
}

func startQueuedActiveSnapshot(t *testing.T, store *Store, image []byte, expect SnapshotExpectation) <-chan error {
	t.Helper()
	done := make(chan error, 1)
	go func() {
		_, err := store.InstallActiveSnapshot(context.Background(), bytes.NewReader(image), expect, participantLimits())
		done <- err
	}()
	deadline := time.Now().Add(10 * time.Second)
	for !activeSnapshotReplacementPending(store) {
		if time.Now().After(deadline) {
			t.Fatal("active replacement did not queue behind the running operation")
		}
		time.Sleep(time.Millisecond)
	}
	return done
}

func TestActiveSnapshotOperationSessionEndsWithOuterOperation(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	top := newMaintenanceTopology(t, 3)
	store := top.Open(t, filepath.Join(t.TempDir(), "placement.db"))
	defer store.Close()
	setActiveSnapshotCommitter(t, store)
	var sessionCtx context.Context
	if _, err := store.GC(ctx, GCOptions{
		Grace: time.Millisecond, MaxObjects: 1,
		Freeze: func(ctx context.Context, fn func() error) error { return fn() },
		Roots: func(ctx context.Context) (GCRoots, error) {
			sessionCtx = context.WithoutCancel(ctx)
			return GCRoots{Generation: "session-generation"}, nil
		},
		Validate: func(context.Context, string) error { return nil },
		Check:    func(context.Context) error { return nil },
	}); err != nil {
		t.Fatalf("GC to capture operation session: %v", err)
	}
	if sessionCtx == nil {
		t.Fatal("GC did not provide an operation-session context")
	}
	image, expect := activeSnapshotSelfImage(t, store)
	if err := store.beginOperation(ctx); err != nil {
		t.Fatal(err)
	}
	held := true
	defer func() {
		if held {
			store.endOperation()
		}
	}()
	swapDone := startQueuedActiveSnapshot(t, store, image, expect)
	staleDone := make(chan error, 1)
	go func() {
		_, err := store.Get(sessionCtx, "after-outer-return")
		staleDone <- err
	}()
	select {
	case err := <-staleDone:
		if !errors.Is(err, ErrActiveSnapshotBusy) {
			t.Fatalf("expired operation session received nested admission: %v", err)
		}
	case <-ctx.Done():
		t.Fatalf("expired-session operation did not finish: %v", ctx.Err())
	}
	store.endOperation()
	held = false
	select {
	case err := <-swapDone:
		if err != nil {
			t.Fatalf("replacement after expired session: %v", err)
		}
	case <-ctx.Done():
		t.Fatalf("replacement did not drain the expired session: %v", ctx.Err())
	}
}

func TestActiveSnapshotNestedMaintenanceFailsFast(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	top := newMaintenanceTopology(t, 3)
	store := top.Open(t, filepath.Join(t.TempDir(), "placement.db"))
	defer store.Close()
	var nested []error
	var once sync.Once
	if _, err := store.GC(ctx, GCOptions{
		Grace: time.Millisecond, MaxObjects: 1,
		Freeze: func(ctx context.Context, fn func() error) error { return fn() },
		Roots: func(ctx context.Context) (GCRoots, error) {
			once.Do(func() {
				_, repairErr := store.Repair(ctx, testMaintenanceOptions())
				_, rebalanceErr := store.Rebalance(ctx, testMaintenanceOptions())
				nested = append(nested, repairErr, rebalanceErr)
			})
			return GCRoots{Generation: "nested-maintenance-generation"}, nil
		},
		Validate: func(context.Context, string) error { return nil },
		Check:    func(context.Context) error { return nil },
	}); err != nil {
		t.Fatalf("outer GC: %v", err)
	}
	opts := testMaintenanceOptions()
	once = sync.Once{}
	opts.Check = func(ctx context.Context) error {
		once.Do(func() {
			_, err := store.GC(ctx, GCOptions{
				Grace: time.Millisecond, MaxObjects: 1,
				Freeze: func(ctx context.Context, fn func() error) error { return fn() },
				Roots: func(context.Context) (GCRoots, error) {
					return GCRoots{Generation: "nested-gc-generation"}, nil
				},
				Validate: func(context.Context, string) error { return nil },
				Check:    func(context.Context) error { return nil },
			})
			nested = append(nested, err)
		})
		return nil
	}
	if _, err := store.Repair(ctx, opts); err != nil {
		t.Fatalf("outer maintenance: %v", err)
	}
	if len(nested) != 3 {
		t.Fatalf("nested maintenance results=%d want 3", len(nested))
	}
	for i, err := range nested {
		if !errors.Is(err, ErrActiveSnapshotBusy) {
			t.Fatalf("nested maintenance %d did not fail fast: %v", i, err)
		}
	}
}

func TestActiveSnapshotCloseInsideSessionFailsFast(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	top := newMaintenanceTopology(t, 3)
	store := top.Open(t, filepath.Join(t.TempDir(), "placement.db"))
	closeResult := make(chan error, 1)
	var once sync.Once
	_, err := store.GC(ctx, GCOptions{
		Grace: time.Millisecond, MaxObjects: 1,
		Freeze: func(ctx context.Context, fn func() error) error { return fn() },
		Roots: func(context.Context) (GCRoots, error) {
			once.Do(func() {
				go func() { closeResult <- store.Close() }()
				select {
				case closeErr := <-closeResult:
					if !errors.Is(closeErr, ErrActiveSnapshotBusy) {
						t.Fatalf("Close inside operation session: %v", closeErr)
					}
				case <-time.After(2 * time.Second):
					t.Fatal("Close waited behind its own operation session")
				}
			})
			return GCRoots{Generation: "close-session-generation"}, nil
		},
		Validate: func(context.Context, string) error { return nil },
		Check:    func(context.Context) error { return nil },
	})
	if err != nil {
		t.Fatalf("outer GC after rejected Close: %v", err)
	}
	if _, err := store.Stat(ctx, "still-open"); !errors.Is(err, backend.ErrNotFound) {
		t.Fatalf("rejected callback Close damaged the store: %v", err)
	}
	if err := store.Close(); err != nil {
		t.Fatalf("close after GC: %v", err)
	}
}

func TestActiveSnapshotGCCommitDoesNotDeadlockQueuedWriter(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	top := newMaintenanceTopology(t, 3)
	store := top.Open(t, filepath.Join(t.TempDir(), "placement.db"))
	defer store.Close()
	payload := []byte("orphan placement record")
	if err := store.Put(ctx, "orphan", bytes.NewReader(payload), int64(len(payload))); err != nil {
		t.Fatal(err)
	}
	image, expect := activeSnapshotSelfImage(t, store)
	commit := newQueuedReplacementCommit()
	commit.install(t, store)
	walks := 0
	gcDone := make(chan error, 1)
	go func() {
		report, err := store.GC(ctx, GCOptions{
			Grace: time.Millisecond, MaxObjects: 10,
			Freeze: func(ctx context.Context, fn func() error) error { return fn() },
			Roots: func(ctx context.Context) (GCRoots, error) {
				walks++
				return GCRoots{Generation: "gc-session-generation"}, store.WalkRecords(ctx, func(string, Record) error { return nil })
			},
			Validate: func(context.Context, string) error { return nil },
			Check:    func(context.Context) error { return nil },
		})
		if err == nil && report.RemovedPlacements != 1 {
			err = fmt.Errorf("GC removed %d placements, want 1", report.RemovedPlacements)
		}
		gcDone <- err
	}()
	select {
	case <-commit.entered:
	case <-ctx.Done():
		t.Fatal("GC did not reach its placement prune commit")
	}
	swapDone := startQueuedActiveSnapshot(t, store, image, expect)
	close(commit.release)
	select {
	case err := <-gcDone:
		if err != nil {
			t.Fatalf("GC did not survive a queued replacement writer: %v", err)
		}
	case <-ctx.Done():
		t.Fatal("GC commit deadlocked behind a queued replacement writer")
	}
	if walks < 2 {
		t.Fatalf("GC Roots observed %d times, want the post-prune re-entry too", walks)
	}
	select {
	case err := <-swapDone:
		if err == nil {
			t.Fatal("replacement installed a candidate older than GC's committed mutation")
		}
		if errors.Is(err, ErrStoreUnavailable) {
			t.Fatalf("queued replacement poisoned the store: %v", err)
		}
	case <-ctx.Done():
		t.Fatal("queued replacement did not finish after GC")
	}
}

func TestActiveSnapshotMaintenanceCommitDoesNotDeadlockQueuedWriter(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	top := newTopology(t, 4)
	store := top.Open(t, filepath.Join(t.TempDir(), "placement.db"))
	defer store.Close()
	payload := bytes.Repeat([]byte("rebalance while a replacement is queued"), 64)
	if err := store.Put(ctx, "key", bytes.NewReader(payload), int64(len(payload))); err != nil {
		t.Fatal(err)
	}
	before, err := store.Lookup(ctx, "key")
	if err != nil {
		t.Fatal(err)
	}
	drain := before.Replicas[0]
	top.mu.Lock()
	for i := range top.members {
		if top.members[i].NodeID == drain.NodeID {
			top.members[i].Draining = true
		}
	}
	top.mu.Unlock()
	image, expect := activeSnapshotSelfImage(t, store)
	commit := newQueuedReplacementCommit()
	commit.install(t, store)
	rebalanceDone := make(chan error, 1)
	go func() {
		report, err := store.Rebalance(ctx, testMaintenanceOptions())
		if err == nil && (report.Moved != 1 || report.Copied != 1) {
			err = fmt.Errorf("rebalance report=%+v", report)
		}
		rebalanceDone <- err
	}()
	select {
	case <-commit.entered:
	case <-ctx.Done():
		t.Fatal("rebalance did not reach its volume commit")
	}
	swapDone := startQueuedActiveSnapshot(t, store, image, expect)
	close(commit.release)
	select {
	case err := <-rebalanceDone:
		if err != nil {
			t.Fatalf("rebalance did not survive a queued replacement writer: %v", err)
		}
	case <-ctx.Done():
		t.Fatal("maintenance commit deadlocked behind a queued replacement writer")
	}
	select {
	case err := <-swapDone:
		if err == nil {
			t.Fatal("replacement installed a candidate older than rebalance's committed mutation")
		}
		if errors.Is(err, ErrStoreUnavailable) {
			t.Fatalf("queued replacement poisoned the store: %v", err)
		}
	case <-ctx.Done():
		t.Fatal("queued replacement did not finish after rebalance")
	}
	if got := readObject(t, store, "key"); !bytes.Equal(got, payload) {
		t.Fatal("rebalance or rejected replacement lost the object")
	}
}

func TestActiveSnapshotGCFreezeDoesNotInvertFileLock(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	top := newMaintenanceTopology(t, 3)
	store := top.Open(t, filepath.Join(t.TempDir(), "placement.db"))
	defer store.Close()
	payload := []byte("direct file request crosses the file mutex")
	if err := store.Put(ctx, "key", bytes.NewReader(payload), int64(len(payload))); err != nil {
		t.Fatal(err)
	}
	image, expect := activeSnapshotSelfImage(t, store)
	setActiveSnapshotCommitter(t, store)
	fileMu := &sync.Mutex{}
	fileMu.Lock()
	gcAdmitted := make(chan struct{})
	gcDone := make(chan error, 1)
	go func() {
		report, err := store.GC(ctx, GCOptions{
			Grace: time.Millisecond, MaxObjects: 10,
			Freeze: func(_ context.Context, fn func() error) error {
				close(gcAdmitted)
				fileMu.Lock()
				defer fileMu.Unlock()
				return fn()
			},
			Roots: func(context.Context) (GCRoots, error) {
				return GCRoots{Generation: "quiesced-generation"}, nil
			},
			Validate: func(context.Context, string) error { return nil },
			Check:    func(context.Context) error { return nil },
		})
		if err == nil && report.RemovedPlacements != 1 {
			err = fmt.Errorf("GC removed %d placements, want 1", report.RemovedPlacements)
		}
		gcDone <- err
	}()
	select {
	case <-gcAdmitted:
	case <-ctx.Done():
		t.Fatal("GC never entered Freeze")
	}
	swapDone := startQueuedActiveSnapshot(t, store, image, expect)
	// A direct file request would hold fileMu and then request Store
	// admission. With a replacement queued, it must fail fast instead of
	// waiting for the Store gate while GC waits for fileMu.
	if _, err := store.Get(ctx, "key"); !errors.Is(err, ErrActiveSnapshotBusy) {
		t.Fatalf("direct request while GC waits for file mutex: %v", err)
	}
	fileMu.Unlock()
	select {
	case err := <-gcDone:
		if err != nil {
			t.Fatalf("GC deadlocked across the file mutex: %v", err)
		}
	case <-ctx.Done():
		t.Fatal("GC remained blocked behind the file mutex")
	}
	select {
	case err := <-swapDone:
		if err == nil {
			t.Fatal("replacement installed a candidate older than GC's committed mutation")
		}
		if errors.Is(err, ErrStoreUnavailable) {
			t.Fatalf("queued replacement poisoned the store: %v", err)
		}
	case <-ctx.Done():
		t.Fatal("queued replacement did not finish after GC")
	}
}
