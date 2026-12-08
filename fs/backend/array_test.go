package backend

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type arrayPartBarrier struct {
	armed       atomic.Bool
	entered     chan struct{}
	release     chan struct{}
	enteredOnce sync.Once
	releaseOnce sync.Once
}

func newArrayPartBarrier() *arrayPartBarrier {
	return &arrayPartBarrier{entered: make(chan struct{}), release: make(chan struct{})}
}

func (b *arrayPartBarrier) unblock() {
	b.releaseOnce.Do(func() { close(b.release) })
}

type arrayPartPutGate struct {
	*Local
	barrier *arrayPartBarrier
}

func (b *arrayPartPutGate) Put(ctx context.Context, key string, r io.Reader, size int64) error {
	if b.barrier.armed.Load() && strings.Contains(key, "/parts/") {
		b.barrier.enteredOnce.Do(func() {
			close(b.barrier.entered)
			<-b.barrier.release
		})
	}
	return b.Local.Put(ctx, key, r, size)
}

type arrayRecordPutGate struct {
	*Local
	barrier *arrayPartBarrier
}

func (b *arrayRecordPutGate) Put(ctx context.Context, key string, r io.Reader, size int64) error {
	if b.barrier.armed.Load() && strings.Contains(key, "/objects/") {
		b.barrier.enteredOnce.Do(func() {
			close(b.barrier.entered)
			<-b.barrier.release
		})
	}
	return b.Local.Put(ctx, key, r, size)
}

func (b *arrayRecordPutGate) PutImmutable(ctx context.Context, key string, r io.Reader, size int64) error {
	if b.barrier.armed.Load() && strings.Contains(key, "/objects/") {
		b.barrier.enteredOnce.Do(func() {
			close(b.barrier.entered)
			<-b.barrier.release
		})
	}
	return b.Local.PutImmutable(ctx, key, r, size)
}

func TestArrayConcurrentRepairDeleteDoesNotResurrect(t *testing.T) {
	cases := []struct {
		level          string
		n, group, k, m int
	}{
		{"raid0", 3, 0, 0, 0}, {"raid1", 3, 0, 0, 0},
		{"raid5", 4, 0, 0, 0}, {"raid6", 5, 0, 0, 0},
		{"raid10", 6, 0, 0, 0}, {"raid50", 6, 3, 0, 0}, {"raid60", 8, 4, 0, 0},
		{"ec", 6, 0, 4, 2},
	}
	for _, c := range cases {
		t.Run(c.level, func(t *testing.T) {
			ctx := context.Background()
			root := t.TempDir()
			barrier := newArrayPartBarrier()
			options := ArrayOptions{ID: "repair-delete-" + c.level, Level: c.level, GroupSize: c.group, DataShards: c.k, ParityShards: c.m, TempDir: t.TempDir()}
			for i := 0; i < c.n; i++ {
				local, err := NewLocal(filepath.Join(root, string(rune('a'+i))))
				if err != nil {
					t.Fatal(err)
				}
				gate := &arrayPartPutGate{Local: local, barrier: barrier}
				options.Members = append(options.Members, ArrayMember{ID: string(rune('a' + i)), Backend: gate})
			}
			writer, err := NewArray(ctx, options)
			if err != nil {
				t.Fatal(err)
			}
			repairer, err := NewArray(ctx, options)
			if err != nil {
				t.Fatal(err)
			}
			payload := bytes.Repeat([]byte("repair/delete race\n"), 2048)
			const key = "chunks/repair-delete"
			if err := writer.PutImmutable(ctx, key, bytes.NewReader(payload), int64(len(payload))); err != nil {
				t.Fatal(err)
			}
			barrier.armed.Store(true)
			repairDone := make(chan error, 1)
			go func() { repairDone <- repairer.Repair(ctx, key) }()
			deleted := false
			select {
			case <-barrier.entered:
				if err := writer.Delete(ctx, key); err != nil {
					if !errors.Is(err, ErrArrayBusy) {
						barrier.unblock()
						t.Fatal(err)
					}
				} else {
					deleted = true
				}
				barrier.unblock()
				select {
				case err := <-repairDone:
					if err != nil {
						t.Fatalf("repair after concurrent delete: %v", err)
					}
				case <-time.After(5 * time.Second):
					t.Fatal("repair did not finish")
				}
			case err := <-repairDone:
				if err == nil {
					t.Fatal("repair completed without reaching its part publication")
				}
			case <-time.After(5 * time.Second):
				barrier.unblock()
				t.Fatal("repair did not reach its part publication")
			}
			if !deleted {
				if err := writer.Delete(ctx, key); err != nil {
					t.Fatal(err)
				}
			}
			if _, err := writer.Get(ctx, key); !errors.Is(err, ErrNotFound) {
				t.Fatalf("concurrent repair resurrected a completed delete: %v", err)
			}
		})
	}
}

func TestArrayConcurrentRepairDifferentKeyWriteProgresses(t *testing.T) {
	cases := []struct {
		level          string
		n, group, k, m int
	}{
		{"raid5", 4, 0, 0, 0},
		{"ec", 6, 0, 4, 2},
	}
	for _, c := range cases {
		t.Run(c.level, func(t *testing.T) {
			ctx := context.Background()
			root := t.TempDir()
			barrier := newArrayPartBarrier()
			defer barrier.unblock()
			options := ArrayOptions{ID: "repair-write-" + c.level, Level: c.level, GroupSize: c.group, DataShards: c.k, ParityShards: c.m, TempDir: t.TempDir()}
			for i := 0; i < c.n; i++ {
				local, err := NewLocal(filepath.Join(root, string(rune('a'+i))))
				if err != nil {
					t.Fatal(err)
				}
				gate := &arrayPartPutGate{Local: local, barrier: barrier}
				options.Members = append(options.Members, ArrayMember{ID: string(rune('a' + i)), Backend: gate})
			}
			writer, err := NewArray(ctx, options)
			if err != nil {
				t.Fatal(err)
			}
			repairer, err := NewArray(ctx, options)
			if err != nil {
				t.Fatal(err)
			}
			const repairKey = "chunks/repair-source"
			payload := bytes.Repeat([]byte("repair/write concurrency\n"), 2048)
			if err := writer.PutImmutable(ctx, repairKey, bytes.NewReader(payload), int64(len(payload))); err != nil {
				t.Fatal(err)
			}
			barrier.armed.Store(true)
			repairDone := make(chan error, 1)
			go func() { repairDone <- repairer.Repair(ctx, repairKey) }()
			select {
			case <-barrier.entered:
			case err := <-repairDone:
				t.Fatalf("repair completed before its part publication: %v", err)
			case <-time.After(5 * time.Second):
				barrier.unblock()
				t.Fatal("repair did not reach its part publication")
			}
			writeKey := "chunks/concurrent-write"
			for suffix := 0; ; suffix++ {
				candidate := fmt.Sprintf("%s-%d", writeKey, suffix)
				if mutationStripe(arrayMutationLockKey(writer.fingerprint, repairKey)) != mutationStripe(arrayMutationLockKey(writer.fingerprint, candidate)) {
					writeKey = candidate
					break
				}
			}
			writePayload := []byte("write completed while repair was reconstructing")
			writeDone := make(chan error, 1)
			go func() {
				writeDone <- writer.PutImmutable(ctx, writeKey, bytes.NewReader(writePayload), int64(len(writePayload)))
			}()
			select {
			case err := <-writeDone:
				if err != nil {
					barrier.unblock()
					t.Fatalf("different-key write during repair: %v", err)
				}
			case <-time.After(5 * time.Second):
				barrier.unblock()
				t.Fatal("different-key write stalled behind per-object repair")
			}
			if got := readArray(t, writer, writeKey); !bytes.Equal(got, writePayload) {
				t.Fatalf("different-key write readback mismatch: %q", got)
			}
			barrier.unblock()
			select {
			case err := <-repairDone:
				if err != nil {
					t.Fatalf("repair after different-key write: %v", err)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("repair did not finish after different-key write")
			}
			if got := readArray(t, writer, repairKey); !bytes.Equal(got, payload) {
				t.Fatal("repair changed the source object")
			}
		})
	}
}

// A mutable Put must not publish a non-deleted commit record after another
// instance completed a Delete and removed the shared parts. The test pauses a
// real Local record publication, lets Delete run, then verifies the observable
// state is either the completed delete or the completed replacement.
func TestArrayConcurrentPutDeleteDoesNotLeaveDanglingCommit(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	barrier := newArrayPartBarrier()
	defer barrier.unblock()
	options := ArrayOptions{ID: "put-delete", Level: "raid1", TempDir: t.TempDir()}
	for i := 0; i < 3; i++ {
		local, err := NewLocal(filepath.Join(root, string(rune('a'+i))))
		if err != nil {
			t.Fatal(err)
		}
		options.Members = append(options.Members, ArrayMember{ID: string(rune('a' + i)), Backend: &arrayRecordPutGate{Local: local, barrier: barrier}})
	}
	writer, err := NewArray(ctx, options)
	if err != nil {
		t.Fatal(err)
	}
	deleter, err := NewArray(ctx, options)
	if err != nil {
		t.Fatal(err)
	}
	const key = "chunks/put-delete"
	seed := []byte("seed")
	if err := writer.PutImmutable(ctx, key, bytes.NewReader(seed), int64(len(seed))); err != nil {
		t.Fatal(err)
	}
	payload := []byte("replacement published with all parts")
	barrier.armed.Store(true)
	putDone := make(chan error, 1)
	go func() { putDone <- writer.Put(ctx, key, bytes.NewReader(payload), int64(len(payload))) }()
	select {
	case <-barrier.entered:
	case err := <-putDone:
		t.Fatalf("put finished before record publication: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("put did not reach record publication")
	}
	deleteErr := deleter.Delete(ctx, key)
	if deleteErr != nil && !errors.Is(deleteErr, ErrArrayBusy) {
		barrier.unblock()
		t.Fatalf("delete after blocked put: %v", deleteErr)
	}
	barrier.unblock()
	select {
	case putErr := <-putDone:
		if deleteErr == nil {
			// A successful delete owns the final state; a concurrent loser may
			// report an error, but it must not leave a readable dangling record.
			if _, err := writer.Get(ctx, key); !errors.Is(err, ErrNotFound) {
				t.Fatalf("concurrent put left a dangling commit after delete: %v", err)
			}
			return
		}
		if putErr != nil {
			t.Fatalf("put after busy delete: %v", putErr)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("put did not finish")
	}
	if got := readArray(t, writer, key); !bytes.Equal(got, payload) {
		t.Fatalf("committed replacement mismatch: %q", got)
	}
}

type immutableOnlyMemory struct{ inner *Memory }

func (b immutableOnlyMemory) Put(ctx context.Context, key string, r io.Reader, size int64) error {
	return b.inner.Put(ctx, key, r, size)
}
func (b immutableOnlyMemory) PutImmutable(ctx context.Context, key string, r io.Reader, size int64) error {
	return b.inner.PutImmutable(ctx, key, r, size)
}
func (b immutableOnlyMemory) Get(ctx context.Context, key string) (io.ReadCloser, error) {
	return b.inner.Get(ctx, key)
}
func (b immutableOnlyMemory) Stat(ctx context.Context, key string) (Object, error) {
	return b.inner.Stat(ctx, key)
}
func (b immutableOnlyMemory) Delete(ctx context.Context, key string) error {
	return b.inner.Delete(ctx, key)
}
func (b immutableOnlyMemory) List(ctx context.Context, prefix string) ([]Object, error) {
	return b.inner.List(ctx, prefix)
}

type ownerProbeMemory struct {
	*Memory
	mu         sync.Mutex
	namespaces []string
	err        error
}

func (b *ownerProbeMemory) ProbeOwnerCleanup(_ context.Context, namespace string) error {
	b.mu.Lock()
	b.namespaces = append(b.namespaces, namespace)
	b.mu.Unlock()
	return b.err
}

func TestArrayMutationRequiresOwnerSafeRelease(t *testing.T) {
	ctx := context.Background()
	options := ArrayOptions{ID: "unsafe-owner", Level: "raid1", TempDir: t.TempDir()}
	for i := range 2 {
		options.Members = append(options.Members, ArrayMember{
			ID: string(rune('a' + i)), Backend: immutableOnlyMemory{inner: NewMemory()},
		})
	}
	array, err := NewArray(ctx, options)
	if err != nil {
		t.Fatal(err)
	}
	err = array.PutImmutable(ctx, "object", strings.NewReader("payload"), 7)
	if !errors.Is(err, ErrArrayUnavailable) || !errors.Is(err, ErrNotSupported) {
		t.Fatalf("owner-unsafe mutation was not fail closed: %v", err)
	}
	if _, err := array.Stat(ctx, "object"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("owner-unsafe mutation published data: %v", err)
	}
}

func TestArrayMutationLockExcludesAnotherProcess(t *testing.T) {
	const rootsEnv, keyEnv = "CPFS_TEST_ARRAY_MUTATION_ROOTS", "CPFS_TEST_ARRAY_MUTATION_KEY"
	const key = "chunks/process-contended"
	if roots := os.Getenv(rootsEnv); roots != "" {
		ctx := context.Background()
		options := ArrayOptions{ID: "process-lock", Level: "raid1", TempDir: os.Getenv("TMPDIR")}
		for i, root := range strings.Split(roots, string(os.PathListSeparator)) {
			local, err := NewLocal(root)
			if err != nil {
				t.Fatal(err)
			}
			options.Members = append(options.Members, ArrayMember{ID: string(rune('a' + i)), Backend: local})
		}
		array, err := NewArray(ctx, options)
		if err != nil {
			t.Fatal(err)
		}
		err = array.Put(ctx, os.Getenv(keyEnv), strings.NewReader("child is coordinated"), 20)
		if os.Getenv("CPFS_TEST_ARRAY_MUTATION_EXPECT_BUSY") == "1" {
			if !errors.Is(err, ErrArrayBusy) {
				t.Fatalf("child mutable write was not rejected: %v", err)
			}
			return
		}
		if err != nil {
			t.Fatal(err)
		}
		return
	}

	ctx := context.Background()
	parent := t.TempDir()
	roots := []string{filepath.Join(parent, "a"), filepath.Join(parent, "b")}
	options := ArrayOptions{ID: "process-lock", Level: "raid1", TempDir: t.TempDir()}
	for i, root := range roots {
		local, err := NewLocal(root)
		if err != nil {
			t.Fatal(err)
		}
		options.Members = append(options.Members, ArrayMember{ID: string(rune('a' + i)), Backend: local})
	}
	array, err := NewArray(ctx, options)
	if err != nil {
		t.Fatal(err)
	}
	if err := array.PutImmutable(ctx, key, strings.NewReader("seed"), 4); err != nil {
		t.Fatal(err)
	}
	lock, err := array.beginMutation(ctx, key, false)
	if err != nil {
		t.Fatal(err)
	}
	command := func(expectBusy bool) error {
		cmd := exec.Command(os.Args[0], "-test.run=^TestArrayMutationLockExcludesAnotherProcess$")
		cmd.Env = append(os.Environ(),
			rootsEnv+"="+strings.Join(roots, string(os.PathListSeparator)),
			keyEnv+"="+key)
		if expectBusy {
			cmd.Env = append(cmd.Env, "CPFS_TEST_ARRAY_MUTATION_EXPECT_BUSY=1")
		}
		output, err := cmd.CombinedOutput()
		if err != nil {
			return fmt.Errorf("%w: %s", err, output)
		}
		return nil
	}
	if err := command(true); err != nil {
		_ = lock.release(ctx)
		t.Fatalf("concurrent child process acquired the mutation: %v", err)
	}
	if got := readArray(t, array, key); string(got) != "seed" {
		_ = lock.release(ctx)
		t.Fatalf("busy child changed committed data: %q", got)
	}
	if err := lock.release(ctx); err != nil {
		t.Fatal(err)
	}
	if err := command(false); err != nil {
		t.Fatalf("child process could not mutate after release: %v", err)
	}
	lockKey := arrayMutationLockKey(array.fingerprint, key)
	if _, err := array.options.Members[array.members(key)[0]].Backend.Stat(ctx, lockKey); !errors.Is(err, ErrNotFound) {
		t.Fatalf("mutation lock was not released: %v", err)
	}
}

func TestArrayMutationReleaseDoesNotDeleteReplacement(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	options := ArrayOptions{ID: "fenced-release", Level: "raid1", TempDir: t.TempDir()}
	for i := range 2 {
		local, err := NewLocal(filepath.Join(root, string(rune('a'+i))))
		if err != nil {
			t.Fatal(err)
		}
		options.Members = append(options.Members, ArrayMember{ID: string(rune('a' + i)), Backend: local})
	}
	array, err := NewArray(ctx, options)
	if err != nil {
		t.Fatal(err)
	}
	const key = "object"
	first, err := array.beginMutation(ctx, key, false)
	if err != nil {
		t.Fatal(err)
	}
	primary := array.options.Members[array.members(key)[0]].Backend
	store := primary.(ImmutableOwnerStore)
	if err := primary.Delete(ctx, first.key); err != nil {
		t.Fatal(err)
	}
	replacement, err := store.AcquireOwner(ctx, first.key)
	if err != nil {
		t.Fatal(err)
	}
	if err := first.release(ctx); !errors.Is(err, ErrOwnerLost) {
		t.Fatalf("old owner release: %v", err)
	}
	if _, err := primary.Stat(ctx, first.key); err != nil {
		t.Fatalf("old owner deleted the replacement: %v", err)
	}
	if err := store.ReleaseOwner(ctx, first.key, replacement); err != nil {
		t.Fatal(err)
	}
}

func TestArrayMutationLockInspectAndConditionalCleanup(t *testing.T) {
	ctx := context.Background()
	options := ArrayOptions{ID: "lock-cleanup", Level: "raid1", TempDir: t.TempDir()}
	for i := range 2 {
		options.Members = append(options.Members, ArrayMember{ID: string(rune('a' + i)), Backend: NewMemory()})
	}
	array, err := NewArray(ctx, options)
	if err != nil {
		t.Fatal(err)
	}
	const key = "chunks/crash-leftover"
	index := array.members(key)[0]
	primary := array.options.Members[index].Backend
	store := primary.(ImmutableOwnerStore)
	lockKey := arrayMutationLockKey(array.fingerprint, key)
	lease, err := store.AcquireOwner(ctx, lockKey)
	if err != nil {
		t.Fatal(err)
	}
	info, err := array.InspectMutationLock(ctx, key)
	if err != nil {
		t.Fatal(err)
	}
	if info.Key != key || info.LockKey != lockKey || info.MemberID != "a" || info.MemberIndex != index || info.MarkerBytes != 32 || len(info.Fingerprint) != 64 {
		t.Fatalf("mutation lock description: %+v", info)
	}
	if err := array.RemoveMutationLock(ctx, key, strings.Repeat("0", 64)); !errors.Is(err, ErrOwnerChanged) {
		t.Fatalf("changed fingerprint cleanup: %v", err)
	}
	if _, err := primary.Stat(ctx, lockKey); err != nil {
		t.Fatalf("rejected cleanup deleted the marker: %v", err)
	}
	if err := store.ReleaseOwner(ctx, lockKey, lease); err != nil {
		t.Fatal(err)
	}
	replacement, err := store.AcquireOwner(ctx, lockKey)
	if err != nil {
		t.Fatal(err)
	}
	if err := array.RemoveMutationLock(ctx, key, info.Fingerprint); !errors.Is(err, ErrOwnerChanged) {
		t.Fatalf("stale inspection cleanup: %v", err)
	}
	if _, err := primary.Stat(ctx, lockKey); err != nil {
		t.Fatalf("stale cleanup deleted the replacement: %v", err)
	}
	current, err := array.InspectMutationLock(ctx, key)
	if err != nil {
		t.Fatal(err)
	}
	if err := array.RemoveMutationLock(ctx, key, current.Fingerprint); err != nil {
		t.Fatal(err)
	}
	if _, err := array.InspectMutationLock(ctx, key); !errors.Is(err, ErrNotFound) {
		t.Fatalf("cleaned marker remains: %v", err)
	}
	if err := store.ReleaseOwner(ctx, lockKey, replacement); !errors.Is(err, ErrNotFound) {
		t.Fatalf("cleaned acquisition remained releasable: %v", err)
	}

	// A live same-process mutation must not be cleared through the maintenance
	// API. Cross-process recovery still requires an explicit stop-writes gate.
	const activeKey = "chunks/active"
	active, err := array.beginMutation(ctx, activeKey, false)
	if err != nil {
		t.Fatal(err)
	}
	activeInfo, err := array.InspectMutationLock(ctx, activeKey)
	if err != nil {
		_ = active.release(ctx)
		t.Fatal(err)
	}
	if err := array.RemoveMutationLock(ctx, activeKey, activeInfo.Fingerprint); !errors.Is(err, ErrArrayBusy) {
		_ = active.release(ctx)
		t.Fatalf("live mutation was not protected: %v", err)
	}
	if err := active.release(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestArrayMutationLockMaintenanceRequiresOwnerCapability(t *testing.T) {
	ctx := context.Background()
	options := ArrayOptions{ID: "lock-unsupported", Level: "raid1", TempDir: t.TempDir()}
	for i := range 2 {
		options.Members = append(options.Members, ArrayMember{ID: string(rune('a' + i)), Backend: immutableOnlyMemory{inner: NewMemory()}})
	}
	array, err := NewArray(ctx, options)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := array.InspectMutationLock(ctx, "object"); !errors.Is(err, ErrArrayUnavailable) || !errors.Is(err, ErrNotSupported) {
		t.Fatalf("unsupported inspection: %v", err)
	}
	if err := array.RemoveMutationLock(ctx, "object", strings.Repeat("0", 64)); !errors.Is(err, ErrArrayUnavailable) || !errors.Is(err, ErrNotSupported) {
		t.Fatalf("unsupported cleanup: %v", err)
	}
}

func TestArrayOwnerCleanupProbeReportsEveryCapableMember(t *testing.T) {
	ctx := context.Background()
	first := &ownerProbeMemory{Memory: NewMemory()}
	second := &ownerProbeMemory{Memory: NewMemory(), err: errors.New("provider precondition mismatch")}
	options := ArrayOptions{ID: "probe-owner", Level: "raid1", TempDir: t.TempDir(), Members: []ArrayMember{
		{ID: "a", Backend: first}, {ID: "b", Backend: second},
	}}
	array, err := NewArray(ctx, options)
	if err != nil {
		t.Fatal(err)
	}
	probes, err := array.ProbeOwnerCleanup(ctx)
	if err == nil || !strings.Contains(err.Error(), "member b") {
		t.Fatalf("probe failure was not attributed: %v", err)
	}
	if len(probes) != 1 || probes[0].MemberID != "a" || probes[0].MemberIndex != 0 {
		t.Fatalf("successful probes: %+v", probes)
	}
	for name, member := range map[string]*ownerProbeMemory{"a": first, "b": second} {
		member.mu.Lock()
		namespaces := append([]string(nil), member.namespaces...)
		member.mu.Unlock()
		if len(namespaces) != 1 || namespaces[0] != arrayPrefix+"probes/owner-cleanup" {
			t.Fatalf("member %s namespaces: %v", name, namespaces)
		}
	}

	plain := ArrayOptions{ID: "probe-unsupported", Level: "raid1", TempDir: t.TempDir(), Members: []ArrayMember{
		{ID: "a", Backend: NewMemory()}, {ID: "b", Backend: NewMemory()},
	}}
	unsupported, err := NewArray(ctx, plain)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := unsupported.ProbeOwnerCleanup(ctx); !errors.Is(err, ErrNotSupported) {
		t.Fatalf("unsupported probe: %v", err)
	}
}

type arrayFault struct {
	*Memory
	down            atomic.Bool
	failParts       atomic.Bool
	failRecords     atomic.Bool
	failSuperblocks atomic.Bool
}

func (f *arrayFault) check(key string, write bool) error {
	if f.down.Load() || (write && ((f.failParts.Load() && strings.Contains(key, "/parts/")) || (f.failRecords.Load() && strings.Contains(key, "/objects/")) || (f.failSuperblocks.Load() && key == arrayPrefix+"superblock"))) {
		return errors.New("injected member failure")
	}
	return nil
}

// TestArrayRebuildWindowRejectsWritesAndRestoresFullDurability models an
// online member replacement: the array keeps running, one member comes back
// empty, and the operator rebuilds it with Repair. Writes during that window
// must fail closed without publishing any record; after Repair the same write
// must succeed and every selected member must hold its shard again. RAID0 is
// excluded because a single member loss is unrecoverable there.
func TestArrayRebuildWindowRejectsWritesAndRestoresFullDurability(t *testing.T) {
	ctx := context.Background()
	cases := []struct {
		level          string
		n, group, k, m int
	}{
		{"raid1", 3, 0, 0, 0}, {"raid5", 4, 0, 0, 0}, {"raid6", 5, 0, 0, 0},
		{"raid10", 6, 0, 0, 0}, {"raid50", 6, 3, 0, 0}, {"raid60", 8, 4, 0, 0}, {"ec", 6, 0, 4, 2},
	}
	for _, c := range cases {
		t.Run(c.level, func(t *testing.T) {
			a, faults := testArray(t, c.level, c.n, c.group, c.k, c.m)
			// Striped layouts map each key to a hash-selected member group, so a
			// replaced member only blocks the keys that actually select it.
			var seedKey, nextKey, otherKey string
			for i := 0; i < 512 && (seedKey == "" || nextKey == "" || otherKey == ""); i++ {
				key := fmt.Sprintf("chunks/k%d", i)
				usesReplaced := false
				for _, index := range a.members(key) {
					if index == 0 {
						usesReplaced = true
					}
				}
				switch {
				case usesReplaced && seedKey == "":
					seedKey = key
				case usesReplaced && nextKey == "":
					nextKey = key
				case !usesReplaced && otherKey == "":
					otherKey = key
				}
			}
			if seedKey == "" || nextKey == "" {
				t.Fatalf("%s: no generated key selects the replaced member", c.level)
			}
			seed := []byte("seeded before the member was replaced " + c.level)
			next := []byte("written while the member was rebuilt " + c.level)
			if err := a.Put(ctx, seedKey, bytes.NewReader(seed), int64(len(seed))); err != nil {
				t.Fatal(err)
			}
			// The replacement member is online but empty: no superblock, no parts.
			faults[0].Memory = NewMemory()
			if err := a.Put(ctx, nextKey, bytes.NewReader(next), int64(len(next))); !errors.Is(err, ErrArrayUnavailable) {
				t.Fatalf("write during rebuild window err=%v want ErrArrayUnavailable", err)
			}
			// Writes to a different stripe must continue while the replacement
			// member is rebuilt; they never touch the missing member.
			if otherKey != "" {
				other := []byte("independent stripe write during rebuild " + c.level)
				if err := a.Put(ctx, otherKey, bytes.NewReader(other), int64(len(other))); err != nil {
					t.Fatalf("independent stripe write blocked by rebuild: %v", err)
				}
				if got := readArray(t, a, otherKey); !bytes.Equal(got, other) {
					t.Fatal("independent stripe write readback differs")
				}
			}
			// No member may expose a record for the rejected write, even though
			// healthy members may already hold orphan parts from the failed upload.
			for i := range faults {
				if obj, err := faults[i].Stat(ctx, arrayRecordKey(nextKey)); !errors.Is(err, ErrNotFound) {
					t.Fatalf("member %d published a rejected write: object=%+v err=%v", i, obj, err)
				}
			}
			if _, err := a.Stat(ctx, nextKey); !errors.Is(err, ErrNotFound) {
				t.Fatalf("rejected write became visible: %v", err)
			}
			// The pre-existing object stays readable while the member is rebuilt.
			if got := readArray(t, a, seedKey); !bytes.Equal(got, seed) {
				t.Fatal("degraded read of seeded object differs")
			}
			if err := a.Repair(ctx, seedKey); err != nil {
				t.Fatalf("rebuild replaced member: %v", err)
			}
			if err := a.Put(ctx, nextKey, bytes.NewReader(next), int64(len(next))); err != nil {
				t.Fatalf("write after rebuild: %v", err)
			}
			if got := readArray(t, a, nextKey); !bytes.Equal(got, next) {
				t.Fatal("post-rebuild write readback differs")
			}
			if got := readArray(t, a, seedKey); !bytes.Equal(got, seed) {
				t.Fatal("repaired object readback differs")
			}
			// Durability is only restored when the rebuilt member holds its shard.
			record, err := a.readRecord(ctx, nextKey)
			if err != nil {
				t.Fatal(err)
			}
			for pos, index := range a.members(nextKey) {
				part, err := faults[index].Get(ctx, record.partKey(pos))
				if err != nil {
					t.Fatalf("member %d lacks its shard after rebuild: %v", index, err)
				}
				part.Close()
			}
			if _, err := faults[0].Get(ctx, arrayPrefix+"superblock"); err != nil {
				t.Fatalf("rebuilt member lacks its superblock: %v", err)
			}
		})
	}
}

// TestArrayLocalReplacedMemberRebuildWindow repeats the online replacement
// gate on real Local member trees: the member directory is wiped while the
// array stays open, the replacement member has no superblock or parts, and
// durability only returns after foreground Repair writes them back to disk.
func TestArrayLocalReplacedMemberRebuildWindow(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	const members = 4
	options := ArrayOptions{ID: "local-rebuild", Level: "raid5", TempDir: t.TempDir()}
	locals := make([]*Local, members)
	directories := make([]string, members)
	for i := 0; i < members; i++ {
		directories[i] = filepath.Join(root, fmt.Sprintf("member-%d", i))
		local, err := NewLocal(directories[i])
		if err != nil {
			t.Fatal(err)
		}
		locals[i] = local
		options.Members = append(options.Members, ArrayMember{ID: fmt.Sprintf("m%d", i), Backend: local})
	}
	a, err := NewArray(ctx, options)
	if err != nil {
		t.Fatal(err)
	}
	seed := []byte("local seed object before replacement")
	next := []byte("local object written after the rebuild")
	if err := a.Put(ctx, "chunks/seed", bytes.NewReader(seed), int64(len(seed))); err != nil {
		t.Fatal(err)
	}
	// Replace member 0 by wiping its whole tree: no superblock, no shards.
	if err := os.RemoveAll(directories[0]); err != nil {
		t.Fatal(err)
	}
	if err := a.Put(ctx, "chunks/next", bytes.NewReader(next), int64(len(next))); !errors.Is(err, ErrArrayUnavailable) {
		t.Fatalf("write during Local rebuild window err=%v want ErrArrayUnavailable", err)
	}
	for i := range locals {
		if obj, err := locals[i].Stat(ctx, arrayRecordKey("chunks/next")); !errors.Is(err, ErrNotFound) {
			t.Fatalf("member %d published a rejected Local write: object=%+v err=%v", i, obj, err)
		}
	}
	if got := readArray(t, a, "chunks/seed"); !bytes.Equal(got, seed) {
		t.Fatal("degraded Local read differs")
	}
	if err := a.Repair(ctx, "chunks/seed"); err != nil {
		t.Fatalf("Local rebuild of replaced member: %v", err)
	}
	if _, err := locals[0].Stat(ctx, arrayPrefix+"superblock"); err != nil {
		t.Fatalf("rebuilt Local member lacks its superblock: %v", err)
	}
	if err := a.Put(ctx, "chunks/next", bytes.NewReader(next), int64(len(next))); err != nil {
		t.Fatalf("Local write after rebuild: %v", err)
	}
	record, err := a.readRecord(ctx, "chunks/next")
	if err != nil {
		t.Fatal(err)
	}
	for pos, index := range a.members("chunks/next") {
		part, err := locals[index].Get(ctx, record.partKey(pos))
		if err != nil {
			t.Fatalf("Local member %d lacks its shard after rebuild: %v", index, err)
		}
		part.Close()
	}
	// A fresh open of the same member trees must read both objects back.
	reopened, err := NewArray(ctx, options)
	if err != nil {
		t.Fatal(err)
	}
	if got := readArray(t, reopened, "chunks/seed"); !bytes.Equal(got, seed) {
		t.Fatal("reopened Local seed read differs")
	}
	if got := readArray(t, reopened, "chunks/next"); !bytes.Equal(got, next) {
		t.Fatal("reopened Local write read differs")
	}
	objects, err := reopened.List(ctx, "chunks/")
	if err != nil || len(objects) != 2 {
		t.Fatalf("reopened Local list=%+v err=%v", objects, err)
	}
}

// replaceLocalMember simulates an operator swapping one member directory while
// the array keeps its configured backend: the populated tree is moved aside
// (kept as evidence that it really held a superblock and parts) and a brand-new
// empty directory takes its place at the same path.
func replaceLocalMember(t *testing.T, directory string) string {
	t.Helper()
	moved := directory + ".replaced"
	if err := os.Rename(directory, moved); err != nil {
		t.Fatalf("move member tree aside: %v", err)
	}
	if err := os.MkdirAll(directory, 0o755); err != nil {
		t.Fatalf("create replacement member tree: %v", err)
	}
	return moved
}

func newLocalArray(t *testing.T, level string, n, group, k, m int) (*Array, []*Local, []string) {
	t.Helper()
	root := t.TempDir()
	options := ArrayOptions{ID: "local-" + level, Level: level, GroupSize: group, DataShards: k, ParityShards: m, TempDir: t.TempDir()}
	locals := make([]*Local, n)
	directories := make([]string, n)
	for i := 0; i < n; i++ {
		directories[i] = filepath.Join(root, fmt.Sprintf("member-%d", i))
		local, err := NewLocal(directories[i])
		if err != nil {
			t.Fatal(err)
		}
		locals[i] = local
		options.Members = append(options.Members, ArrayMember{ID: fmt.Sprintf("m%d", i), Backend: local})
	}
	a, err := NewArray(context.Background(), options)
	if err != nil {
		t.Fatal(err)
	}
	return a, locals, directories
}

func localArrayKeys(t *testing.T, a *Array) (seed, next, other string) {
	t.Helper()
	for i := 0; i < 512 && (seed == "" || next == "" || other == ""); i++ {
		key := fmt.Sprintf("chunks/k%d", i)
		usesReplaced := false
		for _, index := range a.members(key) {
			usesReplaced = usesReplaced || index == 0
		}
		switch {
		case usesReplaced && seed == "":
			seed = key
		case usesReplaced && next == "":
			next = key
		case !usesReplaced && other == "":
			other = key
		}
	}
	if seed == "" || next == "" {
		t.Fatal("no generated key selects the replaced member")
	}
	return seed, next, other
}

func assertLocalShards(t *testing.T, a *Array, locals []*Local, key string) {
	t.Helper()
	record, err := a.readRecord(context.Background(), key)
	if err != nil {
		t.Fatal(err)
	}
	for pos, index := range a.members(key) {
		part, err := locals[index].Get(context.Background(), record.partKey(pos))
		if err != nil {
			t.Fatalf("member %d lacks its shard for %q: %v", index, key, err)
		}
		part.Close()
	}
}

// TestArrayLocalMemberDirectoryReplacement repeats the online replacement gate
// on real Local member trees with an actual directory swap, in both an online
// window (other stripes keep writing) and a quiesced window (replace, repair,
// resume). It covers raid1/5/6/10/50/60/ec; raid0 stays excluded because one
// lost member is unrecoverable.
func TestArrayLocalMemberDirectoryReplacement(t *testing.T) {
	ctx := context.Background()
	cases := []struct {
		level          string
		n, group, k, m int
	}{
		{"raid1", 3, 0, 0, 0}, {"raid5", 4, 0, 0, 0}, {"raid6", 5, 0, 0, 0},
		{"raid10", 6, 0, 0, 0}, {"raid50", 6, 3, 0, 0}, {"raid60", 8, 4, 0, 0}, {"ec", 6, 0, 4, 2},
	}
	for _, c := range cases {
		for _, mode := range []string{"online", "quiesced"} {
			t.Run(c.level+"/"+mode, func(t *testing.T) {
				a, locals, directories := newLocalArray(t, c.level, c.n, c.group, c.k, c.m)
				seed, next, other := localArrayKeys(t, a)
				seedBody := []byte("seeded before the directory swap " + c.level)
				nextBody := []byte("written against the replaced member " + c.level)
				if err := a.Put(ctx, seed, bytes.NewReader(seedBody), int64(len(seedBody))); err != nil {
					t.Fatal(err)
				}
				if _, err := locals[0].Stat(ctx, arrayPrefix+"superblock"); err != nil {
					t.Fatalf("member 0 has no superblock before replacement: %v", err)
				}
				moved := replaceLocalMember(t, directories[0])
				if _, err := locals[0].Stat(ctx, arrayPrefix+"superblock"); !errors.Is(err, ErrNotFound) {
					t.Fatalf("replacement member still exposes the old superblock: %v", err)
				}
				if err := a.Put(ctx, next, bytes.NewReader(nextBody), int64(len(nextBody))); !errors.Is(err, ErrArrayUnavailable) {
					t.Fatalf("%s: write selecting the replaced member err=%v want ErrArrayUnavailable", mode, err)
				}
				for i := range locals {
					if obj, err := locals[i].Stat(ctx, arrayRecordKey(next)); !errors.Is(err, ErrNotFound) {
						t.Fatalf("member %d published a rejected write: object=%+v err=%v", i, obj, err)
					}
				}
				if mode == "online" {
					if other != "" {
						otherBody := []byte("independent stripe during replacement " + c.level)
						if err := a.Put(ctx, other, bytes.NewReader(otherBody), int64(len(otherBody))); err != nil {
							t.Fatalf("independent stripe blocked by replacement: %v", err)
						}
						if got := readArray(t, a, other); !bytes.Equal(got, otherBody) {
							t.Fatal("independent stripe readback differs")
						}
					}
					if got := readArray(t, a, seed); !bytes.Equal(got, seedBody) {
						t.Fatal("degraded read of seeded object differs")
					}
				}
				if err := a.Repair(ctx, seed); err != nil {
					t.Fatalf("rebuild replaced member: %v", err)
				}
				if _, err := locals[0].Stat(ctx, arrayPrefix+"superblock"); err != nil {
					t.Fatalf("rebuilt member lacks its superblock: %v", err)
				}
				if err := a.Put(ctx, next, bytes.NewReader(nextBody), int64(len(nextBody))); err != nil {
					t.Fatalf("write after rebuild: %v", err)
				}
				assertLocalShards(t, a, locals, next)
				if got := readArray(t, a, next); !bytes.Equal(got, nextBody) {
					t.Fatal("post-rebuild readback differs")
				}
				if got := readArray(t, a, seed); !bytes.Equal(got, seedBody) {
					t.Fatal("repaired object readback differs")
				}
				if _, err := os.Stat(moved); err != nil {
					t.Fatalf("replaced tree was not retained: %v", err)
				}
				retired, err := NewLocal(moved)
				if err != nil {
					t.Fatalf("open retained member tree: %v", err)
				}
				if _, err := retired.Stat(ctx, arrayPrefix+"superblock"); err != nil {
					t.Fatalf("retained tree no longer holds the original superblock: %v", err)
				}
				reopenOptions := ArrayOptions{ID: "local-" + c.level, Level: c.level, GroupSize: c.group,
					DataShards: c.k, ParityShards: c.m, TempDir: t.TempDir()}
				for i := range locals {
					reopenOptions.Members = append(reopenOptions.Members, ArrayMember{ID: fmt.Sprintf("m%d", i), Backend: locals[i]})
				}
				reopened, err := NewArray(ctx, reopenOptions)
				if err != nil {
					t.Fatalf("reopen replaced Local array: %v", err)
				}
				if got := readArray(t, reopened, seed); !bytes.Equal(got, seedBody) {
					t.Fatal("reopened seed read differs")
				}
				if got := readArray(t, reopened, next); !bytes.Equal(got, nextBody) {
					t.Fatal("reopened post-rebuild read differs")
				}
			})
		}
	}
}

func TestArrayDedupRejectsMissingPartsAfterPartialRepair(t *testing.T) {
	ctx := context.Background()
	a, faults := testArray(t, "raid1", 2, 0, 0, 0)
	data := []byte("must preserve full mirror durability")
	for _, key := range []string{"chunks/a", "chunks/b"} {
		if err := a.PutImmutable(ctx, key, bytes.NewReader(data), int64(len(data))); err != nil {
			t.Fatal(err)
		}
	}
	// Replace a member, repair just one object, and leave another without a part.
	faults[0].Memory = NewMemory()
	if err := a.Repair(ctx, "chunks/a"); err != nil {
		t.Fatal(err)
	}
	if _, err := a.Stat(ctx, "chunks/b"); !errors.Is(err, ErrArrayUnavailable) {
		t.Fatalf("missing part accepted as durable dedup: %v", err)
	}
	if err := a.PutImmutable(ctx, "chunks/b", bytes.NewReader(data), int64(len(data))); !errors.Is(err, ErrArrayUnavailable) {
		t.Fatalf("immutable dedup masked missing part: %v", err)
	}
	if got := readArray(t, a, "chunks/b"); !bytes.Equal(got, data) {
		t.Fatal("degraded read failed")
	}
	if err := a.Repair(ctx, "chunks/b"); err != nil {
		t.Fatal(err)
	}
	if _, err := a.Stat(ctx, "chunks/b"); err != nil {
		t.Fatal(err)
	}
}

func TestArrayDivergentLiveRecordsFailClosed(t *testing.T) {
	ctx := context.Background()
	a, faults := testArray(t, "raid1", 2, 0, 0, 0)
	const key = "chunks/divergent-live-records"
	older := []byte("older acknowledged representation")
	newer := []byte("newer acknowledged representation")
	if err := a.Put(ctx, key, bytes.NewReader(older), int64(len(older))); err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256([]byte(key))
	recordKey := arrayPrefix + "objects/" + hex.EncodeToString(sum[:])
	olderRecord := readBackendObject(t, ctx, faults[a.members(key)[0]].Memory, recordKey)
	if err := a.Put(ctx, key, bytes.NewReader(newer), int64(len(newer))); err != nil {
		t.Fatal(err)
	}
	newerRecord := readBackendObject(t, ctx, faults[a.members(key)[0]].Memory, recordKey)
	indices := a.members(key)
	// Simulate a delayed old writer restoring only the primary's valid live
	// record. Both copies are individually valid and the legacy format carries no
	// generation, so a first-valid-wins read would silently return either version.
	if err := faults[indices[0]].Memory.Put(ctx, recordKey, bytes.NewReader(olderRecord), int64(len(olderRecord))); err != nil {
		t.Fatal(err)
	}
	for _, operation := range []struct {
		name string
		run  func() error
	}{
		{"get", func() error {
			r, err := a.Get(ctx, key)
			if r != nil {
				_ = r.Close()
			}
			return err
		}},
		{"stat", func() error {
			_, err := a.Stat(ctx, key)
			return err
		}},
		{"repair", func() error { return a.Repair(ctx, key) }},
		{"overwrite", func() error {
			return a.Put(ctx, key, bytes.NewReader([]byte("must not replace")), int64(len("must not replace")))
		}},
	} {
		t.Run(operation.name, func(t *testing.T) {
			err := operation.run()
			if !errors.Is(err, ErrArrayUnavailable) || !errors.Is(err, ErrArrayRecordDivergence) {
				t.Fatalf("divergent live records did not fail closed: %v", err)
			}
		})
	}
	// A failed read/mutation must not select or rewrite either valid record.
	for _, index := range indices {
		got := readBackendObject(t, ctx, faults[index].Memory, recordKey)
		want := newerRecord
		if index == indices[0] {
			want = olderRecord
		}
		if !bytes.Equal(got, want) {
			t.Fatalf("member %d record changed after failed divergence handling", index)
		}
	}
}

// TestArrayDivergentLiveRecordsFromAnotherProcess creates the divergent state
// through a separate process and Local backend. The child writes the complete
// prior record after the new commit, which is the observable result of an old
// writer that ignores the per-object owner marker. Both files remain valid and
// reachable, so the parent must reject every operation without choosing or
// rewriting either representation.
func TestArrayDivergentLiveRecordsFromAnotherProcess(t *testing.T) {
	const (
		rootEnv      = "CPFS_TEST_ARRAY_DIVERGENCE_ROOT"
		recordEnv    = "CPFS_TEST_ARRAY_DIVERGENCE_RECORD"
		payloadEnv   = "CPFS_TEST_ARRAY_DIVERGENCE_PAYLOAD"
		childModeEnv = "CPFS_TEST_ARRAY_DIVERGENCE_CHILD"
	)
	if os.Getenv(childModeEnv) == "1" {
		root := os.Getenv(rootEnv)
		recordKey := os.Getenv(recordEnv)
		payloadPath := os.Getenv(payloadEnv)
		if root == "" || recordKey == "" || payloadPath == "" {
			t.Fatal("divergence child is missing its test inputs")
		}
		payload, err := os.ReadFile(payloadPath)
		if err != nil {
			t.Fatal(err)
		}
		local, err := NewLocal(root)
		if err != nil {
			t.Fatal(err)
		}
		if err := local.Put(t.Context(), recordKey, bytes.NewReader(payload), int64(len(payload))); err != nil {
			t.Fatal(err)
		}
		return
	}

	ctx := t.Context()
	root := t.TempDir()
	roots := []string{filepath.Join(root, "a"), filepath.Join(root, "b")}
	options := ArrayOptions{ID: "process-divergence", Level: "raid1", TempDir: t.TempDir()}
	for index, memberRoot := range roots {
		local, err := NewLocal(memberRoot)
		if err != nil {
			t.Fatal(err)
		}
		options.Members = append(options.Members, ArrayMember{ID: string(rune('a' + index)), Backend: local})
	}
	array, err := NewArray(ctx, options)
	if err != nil {
		t.Fatal(err)
	}
	const key = "chunks/process-divergent-record"
	older := []byte("record published by the first process")
	newer := []byte("record published after the stale writer was delayed")
	if err := array.Put(ctx, key, bytes.NewReader(older), int64(len(older))); err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256([]byte(key))
	recordKey := arrayPrefix + "objects/" + hex.EncodeToString(sum[:])
	indices := array.members(key)
	primary := options.Members[indices[0]].Backend.(*Local)
	olderRecord, err := primary.Get(ctx, recordKey)
	if err != nil {
		t.Fatal(err)
	}
	old, err := io.ReadAll(olderRecord)
	if closeErr := olderRecord.Close(); closeErr != nil {
		t.Fatal(closeErr)
	}
	if err != nil {
		t.Fatal(err)
	}
	if err := array.Put(ctx, key, bytes.NewReader(newer), int64(len(newer))); err != nil {
		t.Fatal(err)
	}
	newerRecord, err := primary.Get(ctx, recordKey)
	if err != nil {
		t.Fatal(err)
	}
	current, err := io.ReadAll(newerRecord)
	if closeErr := newerRecord.Close(); closeErr != nil {
		t.Fatal(closeErr)
	}
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Equal(old, current) {
		t.Fatal("test did not create distinct live records")
	}
	payloadPath := filepath.Join(t.TempDir(), "prior-record")
	if err := os.WriteFile(payloadPath, old, 0600); err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command(os.Args[0], "-test.run=^TestArrayDivergentLiveRecordsFromAnotherProcess$")
	cmd.Env = append(os.Environ(),
		childModeEnv+"=1",
		rootEnv+"="+roots[indices[0]],
		recordEnv+"="+recordKey,
		payloadEnv+"="+payloadPath,
	)
	if output, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("child process did not restore the prior record: %v\n%s", err, output)
	}

	for _, operation := range []struct {
		name string
		run  func() error
	}{
		{"get", func() error {
			r, err := array.Get(ctx, key)
			if r != nil {
				_ = r.Close()
			}
			return err
		}},
		{"stat", func() error { _, err := array.Stat(ctx, key); return err }},
		{"repair", func() error { return array.Repair(ctx, key) }},
		{"put", func() error { return array.Put(ctx, key, bytes.NewReader(newer), int64(len(newer))) }},
		{"put-immutable", func() error {
			return array.PutImmutable(ctx, key, bytes.NewReader(newer), int64(len(newer)))
		}},
		{"delete", func() error { return array.Delete(ctx, key) }},
	} {
		t.Run(operation.name, func(t *testing.T) {
			err := operation.run()
			if !errors.Is(err, ErrArrayUnavailable) || !errors.Is(err, ErrArrayRecordDivergence) {
				t.Fatalf("process-created divergent live records did not fail closed: %v", err)
			}
		})
	}
	for _, index := range indices {
		r, err := options.Members[index].Backend.Get(ctx, recordKey)
		if err != nil {
			t.Fatal(err)
		}
		got, err := io.ReadAll(r)
		if closeErr := r.Close(); closeErr != nil {
			t.Fatal(closeErr)
		}
		if err != nil {
			t.Fatal(err)
		}
		want := current
		if index == indices[0] {
			want = old
		}
		if !bytes.Equal(got, want) {
			t.Fatalf("member %d record changed after process-created divergence", index)
		}
	}
}

func TestArrayRepairConvergesPartialTombstone(t *testing.T) {
	ctx := context.Background()
	a, faults := testArray(t, "raid1", 2, 0, 0, 0)
	const key = "chunks/partial-tombstone"
	payload := []byte("delete must stay deleted after primary loss")
	if err := a.PutImmutable(ctx, key, bytes.NewReader(payload), int64(len(payload))); err != nil {
		t.Fatal(err)
	}
	indices := a.members(key)
	// Let the primary publish the tombstone while the other member still has
	// its old live record. Delete returns unavailable after that partial commit.
	faults[indices[1]].failRecords.Store(true)
	if err := a.Delete(ctx, key); err == nil {
		t.Fatal("partial tombstone replication succeeded")
	}
	faults[indices[1]].failRecords.Store(false)
	if err := a.Repair(ctx, key); !errors.Is(err, ErrNotFound) {
		t.Fatalf("repair of tombstoned object: %v", err)
	}
	// Without converging the tombstone, losing the primary exposes the member's
	// old live record and resurrects the object.
	faults[indices[0]].down.Store(true)
	if _, err := a.Get(ctx, key); !errors.Is(err, ErrNotFound) {
		t.Fatalf("repair left a resurrectable live record: %v", err)
	}
}

func TestArrayDeleteRetryCleansPartsAfterTombstone(t *testing.T) {
	ctx := context.Background()
	a, faults := testArray(t, "raid1", 2, 0, 0, 0)
	const key = "chunks/delete-retry"
	payload := []byte("remove every immutable part before reporting not-found")
	if err := a.PutImmutable(ctx, key, bytes.NewReader(payload), int64(len(payload))); err != nil {
		t.Fatal(err)
	}
	record, err := a.readRecord(ctx, key)
	if err != nil {
		t.Fatal(err)
	}
	indices := a.members(key)
	faults[indices[1]].failParts.Store(true)
	if err := a.Delete(ctx, key); err == nil {
		t.Fatal("delete with one part failure succeeded")
	}
	faults[indices[1]].failParts.Store(false)
	// The tombstone is already durable. Retrying Delete must still complete the
	// pending part cleanup instead of returning ErrNotFound before trying.
	if err := a.Delete(ctx, key); !errors.Is(err, ErrNotFound) {
		t.Fatalf("delete retry after tombstone: %v", err)
	}
	for pos, index := range indices {
		if _, err := faults[index].Memory.Stat(ctx, record.partKey(pos)); !errors.Is(err, ErrNotFound) {
			t.Fatalf("member %d part %d survived delete retry: %v", index, pos, err)
		}
	}
}

func TestArrayInterruptedInitializationAndForeignReplacement(t *testing.T) {
	ctx := context.Background()
	first, second := &arrayFault{Memory: NewMemory()}, &arrayFault{Memory: NewMemory()}
	options := ArrayOptions{ID: "retry-init", Level: "raid1", TempDir: t.TempDir(), Members: []ArrayMember{{ID: "a", Backend: first}, {ID: "b", Backend: second}}}
	second.failSuperblocks.Store(true)
	if _, err := NewArray(ctx, options); err == nil {
		t.Fatal("initial superblock failure ignored")
	}
	second.failSuperblocks.Store(false)
	a, err := NewArray(ctx, options)
	if err != nil {
		t.Fatal(err)
	}
	data := []byte("published after init retry")
	if err := a.PutImmutable(ctx, "object", bytes.NewReader(data), int64(len(data))); err != nil {
		t.Fatal(err)
	}
	first.Memory = NewMemory()
	if err := first.Memory.Put(ctx, "foreign-file", strings.NewReader("secret"), 6); err != nil {
		t.Fatal(err)
	}
	if err := a.Repair(ctx, "object"); !errors.Is(err, ErrArrayLayout) {
		t.Fatalf("foreign namespace accepted: %v", err)
	}
	if _, err := first.Memory.Stat(ctx, arrayPrefix+"superblock"); !errors.Is(err, ErrNotFound) {
		t.Fatal("foreign member was initialized")
	}
}
func (f *arrayFault) Get(ctx context.Context, key string) (io.ReadCloser, error) {
	if err := f.check(key, false); err != nil {
		return nil, err
	}
	return f.Memory.Get(ctx, key)
}
func (f *arrayFault) Stat(ctx context.Context, key string) (Object, error) {
	if err := f.check(key, false); err != nil {
		return Object{}, err
	}
	return f.Memory.Stat(ctx, key)
}
func (f *arrayFault) Put(ctx context.Context, key string, r io.Reader, size int64) error {
	if err := f.check(key, true); err != nil {
		return err
	}
	return f.Memory.Put(ctx, key, r, size)
}
func (f *arrayFault) PutImmutable(ctx context.Context, key string, r io.Reader, size int64) error {
	if err := f.check(key, true); err != nil {
		return err
	}
	return f.Memory.PutImmutable(ctx, key, r, size)
}
func (f *arrayFault) Delete(ctx context.Context, key string) error {
	if err := f.check(key, true); err != nil {
		return err
	}
	return f.Memory.Delete(ctx, key)
}
func (f *arrayFault) List(ctx context.Context, prefix string) ([]Object, error) {
	if err := f.check(prefix, false); err != nil {
		return nil, err
	}
	return f.Memory.List(ctx, prefix)
}

func testArray(t *testing.T, level string, n, group, k, m int) (*Array, []*arrayFault) {
	t.Helper()
	options := ArrayOptions{ID: "test-array", Level: level, GroupSize: group, DataShards: k, ParityShards: m, TempDir: t.TempDir()}
	faults := make([]*arrayFault, n)
	for i := range faults {
		faults[i] = &arrayFault{Memory: NewMemory()}
		options.Members = append(options.Members, ArrayMember{ID: string(rune('a' + i)), Backend: faults[i]})
	}
	a, err := NewArray(context.Background(), options)
	if err != nil {
		t.Fatal(err)
	}
	return a, faults
}
func readArray(t *testing.T, a *Array, key string) []byte {
	t.Helper()
	r, err := a.Get(context.Background(), key)
	if err != nil {
		t.Fatal(err)
	}
	data, err := io.ReadAll(r)
	closeErr := r.Close()
	if err != nil || closeErr != nil {
		t.Fatal(err, closeErr)
	}
	return data
}

func TestArrayLevelsRecoveryAndRepair(t *testing.T) {
	cases := []struct {
		level                string
		n, group, k, m, fail int
	}{
		{"raid0", 3, 0, 0, 0, 0}, {"raid1", 3, 0, 0, 0, 2},
		{"raid5", 4, 0, 0, 0, 1}, {"raid6", 5, 0, 0, 0, 2},
		{"raid10", 6, 0, 0, 0, 1}, {"raid50", 6, 3, 0, 0, 1}, {"raid60", 8, 4, 0, 0, 2},
		{"ec", 6, 0, 4, 2, 2},
	}
	ctx := context.Background()
	for _, c := range cases {
		t.Run(c.level, func(t *testing.T) {
			a, faults := testArray(t, c.level, c.n, c.group, c.k, c.m)
			for _, size := range []int{0, 1, 4097, 3<<20 + 19} {
				payload := make([]byte, size)
				for i := range payload {
					payload[i] = byte(i*31 + size)
				}
				key := "chunks/sample"
				if err := a.Put(ctx, key, bytes.NewReader(payload), int64(size)); err != nil {
					t.Fatal(err)
				}
				if got := readArray(t, a, key); !bytes.Equal(got, payload) {
					t.Fatal("normal read differs")
				}
				record, err := a.readRecord(ctx, key)
				if err != nil {
					t.Fatal(err)
				}
				indices := a.members(key)
				// Corrupt full physical pieces, not just remove metadata. Hash
				// validation must turn them into erasures and use surviving parts.
				for pos := 0; pos < c.fail; pos++ {
					if err := faults[indices[pos]].Memory.Put(ctx, record.partKey(pos), strings.NewReader("bad"), 3); err != nil {
						t.Fatal(err)
					}
				}
				if got := readArray(t, a, key); !bytes.Equal(got, payload) {
					t.Fatal("recovery differs")
				}
				if err := a.Repair(ctx, key); err != nil {
					t.Fatal(err)
				}
				for pos := 0; pos < c.fail; pos++ {
					faults[indices[pos]].down.Store(true)
				}
				if got := readArray(t, a, key); !bytes.Equal(got, payload) {
					t.Fatal("degraded read differs")
				}
				// Restart with failed members still unavailable.
				reopened, err := NewArray(ctx, a.options)
				if err != nil {
					t.Fatal(err)
				}
				if got := readArray(t, reopened, key); !bytes.Equal(got, payload) {
					t.Fatal("reopen differs")
				}
				for _, f := range faults {
					f.down.Store(false)
				}
				objects, err := a.List(ctx, "chunks/")
				if err != nil || len(objects) != 1 || objects[0].Size != int64(size) {
					t.Fatalf("logical list: %+v, %v", objects, err)
				}
				if err := a.Delete(ctx, key); err != nil {
					t.Fatal(err)
				}
				if _, err := a.Get(ctx, key); !errors.Is(err, ErrNotFound) {
					t.Fatal(err)
				}
				if err := a.PutImmutable(ctx, key, bytes.NewReader(payload), int64(size)); err != nil {
					t.Fatal("recreate", err)
				}
			}
			names, err := os.ReadDir(a.options.TempDir)
			if err != nil || len(names) != 0 {
				t.Fatalf("temporary files leaked: %+v, %v", names, err)
			}
		})
	}
}

func TestArrayTooManyFailuresAndStrictWrites(t *testing.T) {
	ctx := context.Background()
	a, f := testArray(t, "raid6", 4, 0, 0, 0)
	key := "data"
	indices := a.members(key)
	f[indices[3]].failParts.Store(true)
	if err := a.PutImmutable(ctx, key, strings.NewReader("payload"), 7); err == nil {
		t.Fatal("partial write succeeded")
	}
	if _, err := a.Stat(ctx, key); !errors.Is(err, ErrNotFound) {
		t.Fatalf("partial write published: %v", err)
	}
	f[indices[3]].failParts.Store(false)
	f[indices[1]].failRecords.Store(true)
	if err := a.PutImmutable(ctx, key, strings.NewReader("payload"), 7); err == nil {
		t.Fatal("partial commit succeeded")
	}
	if _, err := a.Stat(ctx, key); !errors.Is(err, ErrArrayUnavailable) {
		t.Fatalf("incomplete commit accepted: %v", err)
	}
	f[indices[1]].failRecords.Store(false)
	if _, err := a.Stat(ctx, key); err != nil {
		t.Fatal("commit replication retry", err)
	}
	for i := 0; i < 3; i++ {
		f[indices[i]].down.Store(true)
	}
	if _, err := a.Get(ctx, key); !errors.Is(err, ErrArrayUnavailable) {
		t.Fatal("unrecoverable read accepted", err)
	}
}

func TestArrayImmutableConcurrentRepresentations(t *testing.T) {
	ctx := context.Background()
	a, _ := testArray(t, "ec", 5, 0, 3, 2)
	other, err := NewArray(ctx, a.options)
	if err != nil {
		t.Fatal(err)
	}
	payloads := [][]byte{bytes.Repeat([]byte("first"), 1999), bytes.Repeat([]byte("second"), 2321)}
	var wg sync.WaitGroup
	var winners atomic.Int64
	for i := 0; i < 32; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			writer := a
			if i%2 == 1 {
				writer = other
			}
			data := payloads[i%2]
			err := writer.PutImmutable(ctx, "same-raw-hash", bytes.NewReader(data), int64(len(data)))
			if err == nil {
				winners.Add(1)
			} else if !errors.Is(err, ErrExists) {
				t.Error(err)
			}
		}(i)
	}
	wg.Wait()
	if winners.Load() != 1 {
		t.Fatal("winners", winners.Load())
	}
	got := readArray(t, a, "same-raw-hash")
	if !bytes.Equal(got, payloads[0]) && !bytes.Equal(got, payloads[1]) {
		t.Fatal("mixed representations")
	}
}

func TestArrayMemberReplacementAndLayout(t *testing.T) {
	ctx := context.Background()
	a, f := testArray(t, "raid5", 3, 0, 0, 0)
	if err := a.Put(ctx, "key", strings.NewReader("recover me"), 10); err != nil {
		t.Fatal(err)
	}
	index := a.members("key")[0]
	replacement := &arrayFault{Memory: NewMemory()}
	options := a.options
	options.Members = append([]ArrayMember(nil), options.Members...)
	options.Members[index].Backend = replacement
	next, err := NewArray(ctx, options)
	if err != nil {
		t.Fatal(err)
	}
	if string(readArray(t, next, "key")) != "recover me" {
		t.Fatal("replacement lost data")
	}
	if err := next.Repair(ctx, "key"); err != nil {
		t.Fatal(err)
	}
	for i := range f {
		if i != index {
			options.Members[i].Backend.(*arrayFault).down.Store(true)
			break
		}
	}
	if string(readArray(t, next, "key")) != "recover me" {
		t.Fatal("replacement not healed")
	}
	for _, x := range f {
		x.down.Store(false)
	}
	options.Members[0], options.Members[1] = options.Members[1], options.Members[0]
	if _, err := NewArray(ctx, options); !errors.Is(err, ErrArrayLayout) {
		t.Fatal("member reorder accepted", err)
	}
	options = a.options
	options.ID = "other"
	if _, err := NewArray(ctx, options); !errors.Is(err, ErrArrayLayout) {
		t.Fatal("array identity accepted", err)
	}
}

func TestArrayListRequiresEveryStripeGroup(t *testing.T) {
	a, f := testArray(t, "raid10", 4, 0, 0, 0)
	f[0].down.Store(true)
	f[1].down.Store(true)
	if _, err := a.List(context.Background(), ""); !errors.Is(err, ErrArrayUnavailable) {
		t.Fatal(err)
	}
}

func TestArrayListRejectsEmptyReplacementStripeGroup(t *testing.T) {
	ctx := context.Background()
	a, members := testArray(t, "raid10", 4, 0, 0, 0)
	for _, key := range []string{"first", "second", "third"} {
		if err := a.PutImmutable(ctx, key, strings.NewReader(key), int64(len(key))); err != nil {
			t.Fatal(err)
		}
	}
	// Unlike an offline backend, a blank replacement returns a successful empty
	// List. It still cannot prove the lost group's inventory is empty.
	members[0].Memory = NewMemory()
	members[1].Memory = NewMemory()
	if _, err := a.List(ctx, ""); !errors.Is(err, ErrArrayUnavailable) {
		t.Fatalf("incomplete inventory reported success: %v", err)
	}
}
