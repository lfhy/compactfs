package backend

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"sort"
	"strings"
	"sync"
	"time"
)

// ErrArrayUnavailable means the requested durability or reconstruction threshold
// cannot be met. Missing/corrupt pieces are never returned as successful data.
var ErrArrayUnavailable = errors.New("array members unavailable")
var ErrArrayLayout = errors.New("array layout mismatch")

// ErrArrayBusy means another process or Array instance currently owns the
// per-object mutation lock. Read-only operations remain available; callers may
// retry the mutation after the active operation completes.
var ErrArrayBusy = errors.New("array object mutation is busy")

// ErrArrayRecordDivergence means selected members contain commit records whose
// ordering cannot be proven. The legacy record format has no generation, so
// choosing the first valid copy could silently roll an object back to an older
// writer. Distinct live records, distinct tombstone representations, or a
// tombstone which does not describe the exact observed live representation
// produce this error. A tombstone is only authoritative when every observed
// record has the same representation, which preserves partial-Delete
// convergence without hiding an ambiguous deletion of another generation.
var ErrArrayRecordDivergence = errors.New("array commit records diverged")

const arrayPrefix = "cpfs-array/v1/"

// ArrayMember is an independent object namespace. ID and order are persistent.
// Replacing a failed member keeps its ID and requires Repair.
type ArrayMember struct {
	ID      string
	Backend Backend
}

// ArrayOptions places encoded objects across storage members. Level is raid0,
// raid1, raid5, raid6, raid10, raid50, raid60 or ec. RAID0 stripes objects, not
// sectors. RAID10/50/60 stripe objects across fixed mirror/parity groups.
type ArrayOptions struct {
	ID           string
	Level        string
	Members      []ArrayMember
	DataShards   int
	ParityShards int
	GroupSize    int
	// TempDir holds private streaming spool files, removed before return/Close.
	// Memory is bounded by group width, not object or metadata-backup size.
	TempDir  string
	Parallel int
}

// Array borrows resources supplied to NewArray. Operations on one instance are
// concurrency safe. Separate instances coordinate Put/PutImmutable/Delete/Repair
// with a per-object owner marker; a competing mutable operation returns
// ErrArrayBusy. The marker's release is conditional on the exact owner token,
// so a delayed old owner cannot delete a replacement. Members that cannot
// provide that owner-safe primitive fail mutation closed. All selected members
// must persist data and commit records before a write succeeds. Reads can
// reconstruct already committed objects with failed members.
type Array struct {
	options             ArrayOptions
	width, data, parity int
	mirror              bool
	fingerprint         [32]byte
	locks               [64]sync.RWMutex
	// initMu serializes replacement-member initialization on one Array. The
	// superblock is the publication point: once it exists every other caller
	// returns without scanning the namespace. Multiple repair workers reaching
	// an empty member together must not each run the foreign-object scan while
	// sibling writers are publishing records.
	initMu sync.Mutex
}

// ValidateArray checks geometry without opening or writing storage.
func ValidateArray(o ArrayOptions) error {
	_, err := arrayGeometry(o)
	return err
}

func arrayGeometry(o ArrayOptions) (*Array, error) {
	n := len(o.Members)
	if len(o.ID) < 1 || len(o.ID) > 128 || strings.ContainsAny(o.ID, "/\\\x00") {
		return nil, errors.New("array requires a stable ID (1..128 characters)")
	}
	if n < 2 || n > 256 || o.Parallel < 0 || o.Parallel > 256 {
		return nil, errors.New("array requires 2..256 members and parallelism in 0..256")
	}
	ids := make(map[string]bool, n)
	for _, m := range o.Members {
		if m.ID == "" || len(m.ID) > 128 || ids[m.ID] {
			return nil, errors.New("array member IDs must be nonempty and unique")
		}
		ids[m.ID] = true
	}
	a := &Array{options: o}
	a.options.Members = append([]ArrayMember(nil), o.Members...)
	a.options.Level = strings.ToLower(o.Level)
	a.width = n
	switch a.options.Level {
	case "raid0":
		a.width, a.data = 1, 1
	case "raid1":
		a.data, a.mirror = 1, true
	case "raid5":
		a.data, a.parity = n-1, 1
		if n < 3 {
			return nil, errors.New("raid5 requires at least 3 members")
		}
	case "raid6":
		a.data, a.parity = n-2, 2
		if n < 4 {
			return nil, errors.New("raid6 requires at least 4 members")
		}
	case "raid10":
		if n < 4 || n%2 != 0 {
			return nil, errors.New("raid10 requires an even number of members, at least 4")
		}
		a.width, a.data, a.mirror = 2, 1, true
	case "raid50", "raid60":
		a.parity = 1
		if a.options.Level == "raid60" {
			a.parity = 2
		}
		if o.GroupSize < a.parity+2 || n%o.GroupSize != 0 || n/o.GroupSize < 2 {
			return nil, errors.New("raid50/60 require at least two equal groups (raid5 >=3, raid6 >=4 members per group)")
		}
		a.width, a.data = o.GroupSize, o.GroupSize-a.parity
	case "ec":
		if o.DataShards < 1 || o.ParityShards < 1 || o.DataShards+o.ParityShards != n {
			return nil, errors.New("ec requires data_shards + parity_shards == member count, both positive")
		}
		a.data, a.parity = o.DataShards, o.ParityShards
	default:
		return nil, fmt.Errorf("unsupported array level %q", o.Level)
	}
	if a.options.Level != "ec" && (o.DataShards != 0 || o.ParityShards != 0) {
		return nil, errors.New("data_shards/parity_shards are only set explicitly for ec")
	}
	if a.options.Level != "raid50" && a.options.Level != "raid60" && o.GroupSize != 0 {
		return nil, errors.New("group_size is only used by raid50/raid60")
	}
	if a.options.Parallel == 0 {
		a.options.Parallel = 8
	}
	a.options.Members = append([]ArrayMember(nil), o.Members...)
	var geometry bytes.Buffer
	fmt.Fprintf(&geometry, "cpfs-array-v1:%s:%s:%d:%d:%d", o.ID, a.options.Level, a.width, a.data, a.parity)
	for _, m := range o.Members {
		fmt.Fprintf(&geometry, ":%d:%s", len(m.ID), m.ID)
	}
	a.fingerprint = sha256.Sum256(geometry.Bytes())
	return a, nil
}

// NewArray checks persistent member identities. Entirely empty arrays are
// initialized; a missing member in a nonempty array stays degraded until Repair.
// Wrong IDs, order or geometry are rejected, including when data is still cached.
func NewArray(ctx context.Context, options ArrayOptions) (*Array, error) {
	return openArray(ctx, options, true)
}

// NewExistingArray opens only an initialized array layout. It never creates a
// superblock or initializes an empty replacement namespace. Enabled members
// must match the configured identity; unavailable members remain degraded.
func NewExistingArray(ctx context.Context, options ArrayOptions) (*Array, error) {
	return openArray(ctx, options, false)
}

func openArray(ctx context.Context, options ArrayOptions, initialize bool) (*Array, error) {
	a, err := arrayGeometry(options)
	if err != nil {
		return nil, err
	}
	valid, missing := 0, 0
	for i, m := range a.options.Members {
		if m.Backend == nil {
			return nil, errors.New("nil array backend")
		}
		if _, ok := m.Backend.(ImmutablePutter); !ok {
			return nil, errors.New("array members must support atomic PutImmutable")
		}
		data, err := a.memberRecord(ctx, i)
		switch {
		case errors.Is(err, ErrNotFound):
			missing++
		case err != nil:
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			// An existing array can be opened for degraded reads.
		case !bytes.Equal(data, a.superblock(i)):
			return nil, fmt.Errorf("%w: member %s has a different ID/order/geometry", ErrArrayLayout, m.ID)
		default:
			valid++
		}
	}
	if valid == 0 {
		if !initialize {
			return nil, ErrArrayUnavailable
		}
		if missing != len(a.options.Members) {
			return nil, ErrArrayUnavailable
		}
		// Do not format a namespace containing another array or ordinary objects.
		for _, m := range a.options.Members {
			objects, err := m.Backend.List(ctx, "")
			if err != nil {
				return nil, err
			}
			if len(objects) != 0 {
				return nil, errors.New("new array member namespace must be empty")
			}
		}
		for i := range a.options.Members {
			if err := a.initializeMember(ctx, i); err != nil {
				return nil, err
			}
		}
	} else if initialize && missing > 0 && valid+missing == len(a.options.Members) {
		// A crash during initial superblock publication must be retryable.
		// Resume automatically only when every namespace is otherwise empty.
		empty := true
		for _, m := range a.options.Members {
			objects, listErr := m.Backend.List(ctx, "")
			if listErr != nil {
				empty = false
				break
			}
			for _, object := range objects {
				if object.Key != arrayPrefix+"superblock" {
					empty = false
					break
				}
			}
			if !empty {
				break
			}
		}
		if empty {
			for i := range a.options.Members {
				if err := a.initializeMember(ctx, i); err != nil {
					return nil, err
				}
			}
		}
	}
	return a, nil
}

func (a *Array) StorageIdentity() string {
	return "array-v1:" + hex.EncodeToString(a.fingerprint[:])
}

func (a *Array) superblock(index int) []byte {
	result := append([]byte("CPFSARR1"), a.fingerprint[:]...)
	return binary.BigEndian.AppendUint16(result, uint16(index))
}

func (a *Array) memberRecord(ctx context.Context, index int) ([]byte, error) {
	r, err := a.options.Members[index].Backend.Get(ctx, arrayPrefix+"superblock")
	if err != nil {
		return nil, err
	}
	defer r.Close()
	return io.ReadAll(io.LimitReader(contextReader{ctx, r}, 1025))
}

func (a *Array) initializeMember(ctx context.Context, index int) error {
	a.initMu.Lock()
	defer a.initMu.Unlock()
	b := a.options.Members[index].Backend
	data := a.superblock(index)
	old, err := a.memberRecord(ctx, index)
	if err == nil {
		if !bytes.Equal(old, data) {
			return ErrArrayLayout
		}
		return nil
	}
	if !errors.Is(err, ErrNotFound) {
		return err
	}
	// An empty replacement is safe. If just its superblock was lost, accept
	// only parts/manifests belonging to this exact layout, never foreign data.
	objects, err := b.List(ctx, "")
	if err != nil {
		return err
	}
	for _, object := range objects {
		// A concurrent initializer may publish the exact superblock between our
		// Get and List. The final PutImmutable compares it below; do not treat a
		// correctly named identity record as foreign data here.
		if object.Key == arrayPrefix+"superblock" {
			continue
		}
		if strings.HasPrefix(object.Key, arrayPrefix+"parts/"+hex.EncodeToString(a.fingerprint[:])+"/") {
			continue
		}
		if strings.HasPrefix(object.Key, arrayPrefix+"objects/") {
			r, err := b.Get(ctx, object.Key)
			if err != nil {
				return err
			}
			body, readErr := io.ReadAll(io.LimitReader(contextReader{ctx, r}, (64<<10)+1))
			readErr = errors.Join(readErr, r.Close())
			if readErr != nil {
				return readErr
			}
			record, parseErr := a.parseRecord(body, "")
			if parseErr == nil && arrayRecordKey(record.key) == object.Key {
				continue
			}
		}
		return fmt.Errorf("%w: replacement member namespace contains foreign objects", ErrArrayLayout)
	}
	err = b.(ImmutablePutter).PutImmutable(ctx, arrayPrefix+"superblock", bytes.NewReader(data), int64(len(data)))
	if errors.Is(err, ErrExists) {
		old, readErr := a.memberRecord(ctx, index)
		if readErr != nil {
			return readErr
		}
		if !bytes.Equal(old, data) {
			return ErrArrayLayout
		}
		return nil
	}
	return err
}

func (a *Array) members(key string) []int {
	hash := sha256.Sum256([]byte(key))
	start := int(binary.BigEndian.Uint64(hash[:8])%uint64(len(a.options.Members)/a.width)) * a.width
	indices := make([]int, a.width)
	rotation := 0
	if a.parity > 0 {
		rotation = int(binary.BigEndian.Uint64(hash[8:16]) % uint64(a.width))
	}
	for i := range indices {
		indices[i] = start + (i+rotation)%a.width
	}
	return indices
}

func arrayRecordKey(key string) string {
	h := sha256.Sum256([]byte(key))
	return arrayPrefix + "objects/" + hex.EncodeToString(h[:])
}

func (a *Array) lock(key string) *sync.RWMutex {
	h := sha256.Sum256([]byte(key))
	return &a.locks[int(h[0])%len(a.locks)]
}

// A persistent per-object lock coordinates separate Array instances and
// processes. The short-lived object lives below the parts namespace, so old
// readers ignore it and the commit format does not change. The in-process
// stripe preserves the existing behavior where concurrent immutable writers
// wait for the current representation and then observe ErrExists.
var arrayMutationStripes [256]chan struct{}

func init() {
	for i := range arrayMutationStripes {
		arrayMutationStripes[i] = make(chan struct{}, 1)
	}
}

type arrayMutationLock struct {
	store  ImmutableOwnerStore
	key    string
	lease  OwnerLease
	stripe chan struct{}
}

// ArrayMutationLockInfo describes one persistent per-object marker. It is
// diagnostic data, not a lease and not evidence that the original writer is
// dead. Fingerprint is the complete marker's SHA-256 identity.
type ArrayMutationLockInfo struct {
	Key         string `json:"key"`
	LockKey     string `json:"lock_key"`
	MemberID    string `json:"member_id"`
	MemberIndex int    `json:"member_index"`
	Fingerprint string `json:"fingerprint"`
	MarkerBytes int64  `json:"marker_bytes"`
}

// ArrayOwnerCleanupProbe identifies one member whose provider completed the
// explicit owner-marker precondition probe. It contains no temporary key,
// token or provider ETag.
type ArrayOwnerCleanupProbe struct {
	MemberID    string `json:"member_id"`
	MemberIndex int    `json:"member_index"`
}

func arrayMutationLockKey(fingerprint [32]byte, key string) string {
	h := sha256.Sum256([]byte(key))
	return arrayPrefix + "parts/" + hex.EncodeToString(fingerprint[:]) + "/locks/" + hex.EncodeToString(h[:])
}

func mutationStripe(lockKey string) chan struct{} {
	hash := sha256.Sum256([]byte(lockKey))
	return arrayMutationStripes[int(hash[0])]
}

func (a *Array) beginMutation(ctx context.Context, key string, wait bool) (*arrayMutationLock, error) {
	return a.beginMutationSkipping(ctx, key, wait, nil)
}

// beginMutationSkipping is the rebuild form of beginMutation: an
// operator-declared unavailable member is not a candidate for the persistent
// owner marker, so a truly unreadable tree cannot wedge the repair. An object
// whose every member is skipped still fails closed.
func (a *Array) beginMutationSkipping(ctx context.Context, key string, wait bool, skip map[string]struct{}) (*arrayMutationLock, error) {
	lockKey := arrayMutationLockKey(a.fingerprint, key)
	stripe := mutationStripe(lockKey)
	select {
	case stripe <- struct{}{}:
	default:
		if !wait {
			// The in-process stripe is only a collision-resistant gate, not an
			// ownership proof: unrelated keys can share it. Preserve the
			// non-blocking mutable-write contract only when this exact object's
			// persistent owner marker already exists. Otherwise wait for the
			// unrelated stripe holder instead of reporting a false ErrArrayBusy.
			indices := a.members(key)
			index := a.readableMutationMember(indices, skip)
			if index < 0 {
				return nil, fmt.Errorf("%w: no readable member for object %q", ErrArrayUnavailable, key)
			}
			_, markerErr := a.options.Members[index].Backend.Stat(ctx, lockKey)
			if markerErr == nil || !errors.Is(markerErr, ErrNotFound) {
				return nil, fmt.Errorf("%w: logical object %q is already being modified", ErrArrayBusy, key)
			}
		}
		select {
		case stripe <- struct{}{}:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}

	indices := a.members(key)
	index := a.readableMutationMember(indices, skip)
	if index < 0 {
		<-stripe
		return nil, fmt.Errorf("%w: no readable member for object %q", ErrArrayUnavailable, key)
	}
	store, ok := a.options.Members[index].Backend.(ImmutableOwnerStore)
	if !ok {
		<-stripe
		return nil, fmt.Errorf("%w: %w: member %s cannot safely release per-object locks", ErrArrayUnavailable, ErrNotSupported, a.options.Members[index].ID)
	}
	lease, err := store.AcquireOwner(ctx, lockKey)
	if errors.Is(err, ErrExists) {
		<-stripe
		return nil, fmt.Errorf("%w: logical object %q; lock %q on member %s", ErrArrayBusy, key, lockKey, a.options.Members[index].ID)
	}
	if err != nil {
		<-stripe
		return nil, fmt.Errorf("%w: acquire mutation lock: %w", ErrArrayUnavailable, err)
	}
	return &arrayMutationLock{store: store, key: lockKey, lease: lease, stripe: stripe}, nil
}

// readableMutationMember returns the first member that is not explicitly
// declared unavailable, or -1 when the whole object is skipped.
func (a *Array) readableMutationMember(indices []int, skip map[string]struct{}) int {
	for _, index := range indices {
		if !a.repairMemberSkipped(index, skip) {
			return index
		}
	}
	return -1
}

// InspectMutationLock reads the exact persistent marker that would make a
// mutation of key return ErrArrayBusy. The marker has no owner identity or
// expiry, so a successful inspection cannot distinguish an active writer from
// a crash leftover.
func (a *Array) InspectMutationLock(ctx context.Context, key string) (ArrayMutationLockInfo, error) {
	clean, err := cleanKey(key)
	if err != nil {
		return ArrayMutationLockInfo{}, err
	}
	if len(clean) > 16384 {
		return ArrayMutationLockInfo{}, errors.New("array object key exceeds 16 KiB")
	}
	index := a.members(clean)[0]
	lockKey := arrayMutationLockKey(a.fingerprint, clean)
	store, ok := a.options.Members[index].Backend.(ImmutableOwnerMaintenance)
	if !ok {
		return ArrayMutationLockInfo{}, fmt.Errorf("%w: %w: member %s cannot inspect per-object locks", ErrArrayUnavailable, ErrNotSupported, a.options.Members[index].ID)
	}
	marker, err := store.InspectOwner(ctx, lockKey)
	if err != nil {
		return ArrayMutationLockInfo{}, fmt.Errorf("inspect array mutation lock for %q: %w", clean, err)
	}
	return ArrayMutationLockInfo{
		Key: clean, LockKey: lockKey, MemberID: a.options.Members[index].ID,
		MemberIndex: index, Fingerprint: marker.Fingerprint(), MarkerBytes: marker.Size(),
	}, nil
}

// RemoveMutationLock conditionally clears a stale marker. It first serializes
// with same-process Array mutations and then requires the marker to match the
// exact inspected fingerprint. Distributed callers must stop every writer and
// establish an explicit offline barrier before invoking it; this operation is
// not online takeover or fencing of a writer that is still running.
func (a *Array) RemoveMutationLock(ctx context.Context, key, fingerprint string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	clean, err := cleanKey(key)
	if err != nil {
		return err
	}
	if len(clean) > 16384 {
		return errors.New("array object key exceeds 16 KiB")
	}
	index := a.members(clean)[0]
	lockKey := arrayMutationLockKey(a.fingerprint, clean)
	stripe := mutationStripe(lockKey)
	select {
	case stripe <- struct{}{}:
		defer func() { <-stripe }()
	default:
		return fmt.Errorf("%w: logical object %q is being modified in this process", ErrArrayBusy, clean)
	}
	store, ok := a.options.Members[index].Backend.(ImmutableOwnerMaintenance)
	if !ok {
		return fmt.Errorf("%w: %w: member %s cannot clean per-object locks", ErrArrayUnavailable, ErrNotSupported, a.options.Members[index].ID)
	}
	observed, err := store.InspectOwner(ctx, lockKey)
	if err != nil {
		if errors.Is(err, ErrNotFound) || errors.Is(err, ErrNotSupported) || errors.Is(err, ErrNotOwnerMarker) {
			return fmt.Errorf("inspect array mutation lock for %q: %w", clean, err)
		}
		return fmt.Errorf("%w: inspect array mutation lock for %q: %w", ErrArrayUnavailable, clean, err)
	}
	if observed.Fingerprint() != fingerprint {
		return fmt.Errorf("remove array mutation lock for %q: %w", clean, ErrOwnerChanged)
	}
	if err := store.RemoveOwnerIfUnchanged(ctx, lockKey, observed); err != nil {
		if errors.Is(err, ErrNotFound) || errors.Is(err, ErrOwnerChanged) {
			return fmt.Errorf("remove array mutation lock for %q: %w", clean, err)
		}
		return fmt.Errorf("%w: remove array mutation lock for %q: %w", ErrArrayUnavailable, clean, err)
	}
	return nil
}

// ProbeOwnerCleanup explicitly verifies conditional owner create/delete
// semantics on every member backend which exposes OwnerCleanupProber. It
// writes only uniquely named temporary markers. Members without that probe
// capability are skipped; if no member exposes it, ErrNotSupported is returned.
// Probe failures are aggregated and never converted to a successful result.
func (a *Array) ProbeOwnerCleanup(ctx context.Context) ([]ArrayOwnerCleanupProbe, error) {
	const namespace = arrayPrefix + "probes/owner-cleanup"
	probes := make([]ArrayOwnerCleanupProbe, 0, len(a.options.Members))
	var failures []error
	for index, member := range a.options.Members {
		if err := ctx.Err(); err != nil {
			failures = append(failures, err)
			break
		}
		prober, ok := member.Backend.(OwnerCleanupProber)
		if !ok {
			continue
		}
		if err := prober.ProbeOwnerCleanup(ctx, namespace); err != nil {
			failures = append(failures, fmt.Errorf("member %s owner cleanup probe: %w", member.ID, err))
			continue
		}
		probes = append(probes, ArrayOwnerCleanupProbe{MemberID: member.ID, MemberIndex: index})
	}
	if len(probes) == 0 && len(failures) == 0 {
		return nil, fmt.Errorf("%w: no member exposes owner cleanup preconditions", ErrNotSupported)
	}
	return probes, errors.Join(failures...)
}

func (l *arrayMutationLock) release(ctx context.Context) error {
	defer func() { <-l.stripe }()
	// Release even when the operation's context was canceled; otherwise a
	// transient failure would leave a permanent fail-closed mutation lock.
	releaseCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
	defer cancel()
	if err := l.store.ReleaseOwner(releaseCtx, l.key, l.lease); err != nil {
		return fmt.Errorf("release array mutation lock %q: %w", l.key, err)
	}
	return nil
}

// parallel waits for every submitted member; no goroutine retains the caller's
// data or file after return, including cancellation and failure.
func (a *Array) parallel(indices []int, fn func(int, int) error) error {
	var wg sync.WaitGroup
	errorsByMember := make([]error, len(indices))
	slots := make(chan struct{}, a.options.Parallel)
	for pos, index := range indices {
		wg.Add(1)
		go func(pos, index int) {
			defer wg.Done()
			slots <- struct{}{}
			defer func() { <-slots }()
			if err := fn(pos, index); err != nil {
				errorsByMember[pos] = fmt.Errorf("member %s: %w", a.options.Members[index].ID, err)
			}
		}(pos, index)
	}
	wg.Wait()
	return errors.Join(errorsByMember...)
}

func (a *Array) Put(ctx context.Context, key string, r io.Reader, size int64) error {
	return a.put(ctx, key, r, size, false)
}
func (a *Array) PutImmutable(ctx context.Context, key string, r io.Reader, size int64) error {
	return a.put(ctx, key, r, size, true)
}

// ImportFile publishes one RAID0 representation from a seekable immutable
// source. A local member can hard-link the already durable raw-cache inode;
// other members stream it directly once, avoiding the array-wide spool copy.
// Layouts that need mirrors/parity retain the existing spool path because
// their parts must be materialized independently.
func (a *Array) ImportFile(ctx context.Context, key string, source *os.File, size int64) (retErr error) {
	if a.options.Level != "raid0" {
		return ErrNotSupported
	}
	clean, err := cleanKey(key)
	if err != nil {
		return err
	}
	key = clean
	if len(key) > 16384 {
		return errors.New("array object key exceeds 16 KiB")
	}
	mu := a.lock(key)
	mu.Lock()
	defer mu.Unlock()
	mutation, err := a.beginMutation(ctx, key, true)
	if err != nil {
		return err
	}
	defer func() { retErr = errors.Join(retErr, mutation.release(ctx)) }()
	old, err := a.readRecordForMutation(ctx, key)
	if err != nil && !errors.Is(err, ErrNotFound) {
		return err
	}
	if old != nil && !old.deleted {
		if err := a.ensureCommitted(ctx, old); err != nil {
			return err
		}
		return ErrExists
	}
	digest, err := a.hashFile(ctx, source, size)
	if err != nil {
		return err
	}
	indices := a.members(key)
	if len(indices) != 1 {
		return ErrNotSupported
	}
	index := indices[0]
	if err := a.checkMember(ctx, index); err != nil {
		return err
	}
	record := &arrayRecord{key: key, layout: a.fingerprint, size: size, partSize: size, digest: digest, modified: time.Now().UnixNano(), stripe: 1, hashes: make([][32]byte, a.width)}
	record.hashes[0] = digest
	member := a.options.Members[index].Backend
	partKey := record.partKey(0)
	if importer, ok := member.(FileImporter); ok {
		err = importer.ImportFile(ctx, partKey, source, size)
		if errors.Is(err, ErrExists) {
			err = a.verifyExistingImportedPart(ctx, record, index)
		}
		if err == nil {
			goto publish
		}
		if !errors.Is(err, ErrNotSupported) {
			return err
		}
	}
	err = member.(ImmutablePutter).PutImmutable(ctx, partKey, io.NewSectionReader(source, 0, size), size)
	if errors.Is(err, ErrExists) {
		err = a.verifyExistingImportedPart(ctx, record, index)
	}
	if err != nil {
		return err
	}

publish:
	primary := member
	data := record.marshal()
	if old != nil && old.deleted {
		err = primary.Put(ctx, arrayRecordKey(key), bytes.NewReader(data), int64(len(data)))
	} else {
		err = primary.(ImmutablePutter).PutImmutable(ctx, arrayRecordKey(key), bytes.NewReader(data), int64(len(data)))
	}
	if errors.Is(err, ErrExists) {
		winner, readErr := a.readRecordForMutation(ctx, key)
		if readErr != nil {
			return readErr
		}
		if winner.deleted {
			return errors.New("concurrent array deletion; retry write")
		}
		if err := a.ensureCommitted(ctx, winner); err != nil {
			return err
		}
		return ErrExists
	}
	if err != nil {
		return err
	}
	if err := a.replicateRecord(ctx, record, old != nil && old.deleted); err != nil {
		return err
	}
	return nil
}

func (a *Array) verifyExistingImportedPart(ctx context.Context, record *arrayRecord, index int) error {
	got, err := a.downloadPart(ctx, record, 0, index)
	if got != nil {
		_ = got.Close()
	}
	return err
}

func (a *Array) put(ctx context.Context, key string, r io.Reader, size int64, immutable bool) (retErr error) {
	clean, err := cleanKey(key)
	if err != nil {
		return err
	}
	key = clean
	if len(key) > 16384 {
		return errors.New("array object key exceeds 16 KiB")
	}
	mu := a.lock(key)
	mu.Lock()
	defer mu.Unlock()
	mutation, err := a.beginMutation(ctx, key, immutable)
	if err != nil {
		return err
	}
	defer func() { retErr = errors.Join(retErr, mutation.release(ctx)) }()
	old, err := a.readRecordForMutation(ctx, key)
	if err != nil && !errors.Is(err, ErrNotFound) {
		return err
	}
	if immutable && old != nil && !old.deleted {
		if err := a.ensureCommitted(ctx, old); err != nil {
			return err
		}
		return ErrExists
	}
	source, err := a.spool(ctx, r, size)
	if err != nil {
		return err
	}
	defer source.Close()
	record, parts, err := a.encode(ctx, key, source)
	if err != nil {
		return err
	}
	defer closeArrayFiles(parts)
	indices := a.members(key)
	if err := a.parallel(indices, func(pos, index int) error {
		if err := a.checkMember(ctx, index); err != nil {
			return err
		}
		file := parts[pos]
		reader := io.NewSectionReader(file.File, 0, record.partSize)
		err := a.options.Members[index].Backend.(ImmutablePutter).PutImmutable(ctx, record.partKey(pos), reader, record.partSize)
		if errors.Is(err, ErrExists) {
			// An interrupted retry may have left a part. Validate it before
			// reusing it; a checksum failure requires explicit Repair.
			got, err := a.downloadPart(ctx, record, pos, index)
			if got != nil {
				got.Close()
			}
			return err
		}
		return err
	}); err != nil {
		return fmt.Errorf("%w: upload parts: %w", ErrArrayUnavailable, err)
	}
	// The primary conditional publish selects exactly one representation.
	// Parts use the representation digest, so competing encoders cannot mix.
	primary := a.options.Members[indices[0]].Backend
	data := record.marshal()
	if immutable && (old == nil || !old.deleted) {
		err = primary.(ImmutablePutter).PutImmutable(ctx, arrayRecordKey(key), bytes.NewReader(data), int64(len(data)))
	} else {
		err = primary.Put(ctx, arrayRecordKey(key), bytes.NewReader(data), int64(len(data)))
	}
	if errors.Is(err, ErrExists) {
		winner, readErr := a.readRecordForMutation(ctx, key)
		if readErr != nil {
			return readErr
		}
		if winner.deleted {
			return errors.New("concurrent array deletion; retry write")
		}
		if err := a.ensureCommitted(ctx, winner); err != nil {
			return err
		}
		return ErrExists
	}
	if err != nil {
		return err
	}
	if err := a.replicateRecord(ctx, record, !immutable || (old != nil && old.deleted)); err != nil {
		return err
	}
	return nil
}

func (a *Array) checkMember(ctx context.Context, index int) error {
	data, err := a.memberRecord(ctx, index)
	if err != nil {
		return err
	}
	if !bytes.Equal(data, a.superblock(index)) {
		return ErrArrayLayout
	}
	return nil
}

// readRecord examines every selected member before accepting a record. The
// legacy CPFSAO01 format has no generation, so the first valid copy is not
// necessarily the newest: an old writer can leave a valid stale live record on
// one member while another member has the acknowledged replacement. Returning
// either value would be a silent lost update. All live copies must therefore be
// byte-identical. Tombstones must all describe the same representation, which
// must also match any live copy; this is the state left by a partial Delete and
// lets Repair converge it. A different tombstone may predate a recreation, so
// it fails closed instead of erasing an ambiguous generation.
// Missing/corrupt members still permit degraded reads from agreeing copies.
func (a *Array) readRecord(ctx context.Context, key string) (*arrayRecord, error) {
	return a.readRecordModeSkipping(ctx, key, false, nil)
}

// readRecordForMutation is stricter than a degraded read. A commit-record read
// or parse error means another member may hold a record which cannot be
// compared. Publishing over it could destroy an acknowledged newer generation
// without evidence. Mutating operations therefore fail closed until the member
// is readable or an operator explicitly selects a recovery copy. ErrNotFound is
// still absence of a record, not an unknown representation.
func (a *Array) readRecordForMutation(ctx context.Context, key string) (*arrayRecord, error) {
	return a.readRecordModeSkipping(ctx, key, true, nil)
}

// readRecordMode keeps the previous two-argument form for callers and tests
// that do not run under a declared-unavailable rebuild.
func (a *Array) readRecordMode(ctx context.Context, key string, strict bool) (*arrayRecord, error) {
	return a.readRecordModeSkipping(ctx, key, strict, nil)
}

// readRecordModeSkipping ignores a member explicitly declared unavailable by
// the operator: a hard read error there is expected and must not wedge a
// tolerant rebuild. Every non-skipped member keeps the existing strict
// divergence/read-error semantics, so an undeclared failure stays fail closed.
func (a *Array) readRecordModeSkipping(ctx context.Context, key string, strict bool, skip map[string]struct{}) (*arrayRecord, error) {
	var failures []error
	var selected *arrayRecord
	var selectedData []byte
	var tombstone *arrayRecord
	var selectedMember int
	var tombstoneMember int
	for _, index := range a.members(key) {
		if a.repairMemberSkipped(index, skip) {
			continue
		}
		r, err := a.options.Members[index].Backend.Get(ctx, arrayRecordKey(key))
		if err != nil {
			if !errors.Is(err, ErrNotFound) {
				failures = append(failures, err)
			}
			continue
		}
		data, err := io.ReadAll(io.LimitReader(contextReader{ctx, r}, 64<<10))
		closeErr := r.Close()
		if err == nil {
			err = closeErr
		}
		if err == nil {
			record, parseErr := a.parseRecord(data, key)
			if parseErr == nil {
				if record.deleted {
					if tombstone == nil {
						tombstone, tombstoneMember = record, index
					} else if !sameArrayRepresentation(tombstone, record) {
						return nil, fmt.Errorf("%w: %w for %q: tombstones on members %s and %s differ", ErrArrayUnavailable, ErrArrayRecordDivergence, key, a.options.Members[tombstoneMember].ID, a.options.Members[index].ID)
					}
					continue
				}
				if selected == nil {
					selected, selectedData, selectedMember = record, data, index
				} else if !bytes.Equal(selectedData, data) {
					return nil, fmt.Errorf("%w: %w for %q on members %s and %s", ErrArrayUnavailable, ErrArrayRecordDivergence, key, a.options.Members[selectedMember].ID, a.options.Members[index].ID)
				}
				continue
			}
			err = parseErr
		}
		failures = append(failures, err)
	}
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	if strict && len(failures) > 0 {
		return nil, fmt.Errorf("%w: %w", ErrArrayUnavailable, errors.Join(failures...))
	}
	if tombstone != nil {
		if selected == nil || sameArrayRepresentation(tombstone, selected) {
			return tombstone, nil
		}
		return nil, fmt.Errorf("%w: %w for %q: tombstone and live record differ", ErrArrayUnavailable, ErrArrayRecordDivergence, key)
	}
	if selected != nil {
		return selected, nil
	}
	if len(failures) > 0 {
		return nil, fmt.Errorf("%w: %w", ErrArrayUnavailable, errors.Join(failures...))
	}
	return nil, ErrNotFound
}

// sameArrayRepresentation ignores the deleted flag because Delete derives its
// tombstone from the exact live record rather than re-encoding the payload.
func sameArrayRepresentation(a, b *arrayRecord) bool {
	if a == nil || b == nil || a.layout != b.layout || a.key != b.key ||
		a.size != b.size || a.partSize != b.partSize || a.stripe != b.stripe ||
		a.modified != b.modified || a.digest != b.digest || len(a.hashes) != len(b.hashes) {
		return false
	}
	for i := range a.hashes {
		if a.hashes[i] != b.hashes[i] {
			return false
		}
	}
	return true
}

func (a *Array) replicateRecord(ctx context.Context, record *arrayRecord, overwrite bool) error {
	return a.replicateRecordSkipping(ctx, record, overwrite, nil)
}

func (a *Array) replicateRecordSkipping(ctx context.Context, record *arrayRecord, overwrite bool, skip map[string]struct{}) error {
	data := record.marshal()
	err := a.parallel(a.members(record.key), func(_, index int) error {
		if a.repairMemberSkipped(index, skip) {
			return nil
		}
		if err := a.checkMember(ctx, index); err != nil {
			return err
		}
		b := a.options.Members[index].Backend
		var err error
		if overwrite {
			err = b.Put(ctx, arrayRecordKey(record.key), bytes.NewReader(data), int64(len(data)))
		} else {
			// A normal Stat/dedup hit reads small records; it must not issue an
			// fsync or conditional S3 upload on every healthy member.
			r, readErr := b.Get(ctx, arrayRecordKey(record.key))
			if readErr == nil {
				got, e := io.ReadAll(io.LimitReader(contextReader{ctx, r}, 64<<10))
				e = errors.Join(e, r.Close())
				if e != nil {
					return e
				}
				if !bytes.Equal(got, data) {
					return errors.New("array commit record conflict")
				}
				return nil
			}
			if !errors.Is(readErr, ErrNotFound) {
				return readErr
			}
			err = b.(ImmutablePutter).PutImmutable(ctx, arrayRecordKey(record.key), bytes.NewReader(data), int64(len(data)))
			if errors.Is(err, ErrExists) {
				r, readErr := b.Get(ctx, arrayRecordKey(record.key))
				if readErr != nil {
					return readErr
				}
				got, readErr := io.ReadAll(io.LimitReader(contextReader{ctx, r}, 64<<10))
				closeErr := r.Close()
				if readErr != nil {
					return readErr
				}
				if closeErr != nil {
					return closeErr
				}
				if !bytes.Equal(got, data) {
					return errors.New("array commit record conflict")
				}
				err = nil
			}
		}
		return err
	})
	if err != nil {
		return fmt.Errorf("%w: commit replicas: %w", ErrArrayUnavailable, err)
	}
	return nil
}

func (a *Array) repairMemberSkipped(index int, skip map[string]struct{}) bool {
	if len(skip) == 0 {
		return false
	}
	_, ok := skip[a.options.Members[index].ID]
	return ok
}

// initializeRepairMembers restores superblocks on the reachable members of a
// tombstoned object before its tombstone is replicated. A replacement member
// that only had an empty tree still needs the same superblock as any other
// repaired object; skipped members are intentionally left untouched.
func (a *Array) initializeRepairMembers(ctx context.Context, key string, skip map[string]struct{}) error {
	return a.parallel(a.members(key), func(_, index int) error {
		if a.repairMemberSkipped(index, skip) {
			return nil
		}
		return a.initializeMember(ctx, index)
	})
}

// ensureCommitted checks that all parts still exist before acknowledging dedup.
// Repairing one object may have restored a member superblock, while its other
// objects are still missing. Replicating just records would mask that loss.
func (a *Array) ensureCommitted(ctx context.Context, record *arrayRecord) error {
	if err := a.parallel(a.members(record.key), func(pos, index int) error {
		if err := a.checkMember(ctx, index); err != nil {
			return err
		}
		object, err := a.options.Members[index].Backend.Stat(ctx, record.partKey(pos))
		if err != nil {
			return err
		}
		if object.Size != record.partSize {
			return errors.New("array part size mismatch; repair required")
		}
		return nil
	}); err != nil {
		return fmt.Errorf("%w: incomplete object parts: %w", ErrArrayUnavailable, err)
	}
	return a.replicateRecord(ctx, record, false)
}

// Stat also completes interrupted commit-record replication. It never lets a
// failed partial write be accepted as a fully redundant deduplication hit.
func (a *Array) Stat(ctx context.Context, key string) (Object, error) {
	clean, err := cleanKey(key)
	if err != nil {
		return Object{}, err
	}
	key = clean
	mu := a.lock(key)
	mu.Lock()
	defer mu.Unlock()
	record, err := a.readRecordForMutation(ctx, key)
	if err != nil {
		return Object{}, err
	}
	if record.deleted {
		return Object{}, ErrNotFound
	}
	if err := a.ensureCommitted(ctx, record); err != nil {
		return Object{}, err
	}
	return record.object(), nil
}

func (a *Array) Get(ctx context.Context, key string) (io.ReadCloser, error) {
	clean, err := cleanKey(key)
	if err != nil {
		return nil, err
	}
	key = clean
	mu := a.lock(key)
	mu.RLock()
	defer mu.RUnlock()
	record, err := a.readRecord(ctx, key)
	if err != nil {
		return nil, err
	}
	if record.deleted {
		return nil, ErrNotFound
	}
	return a.decode(ctx, record)
}

func (a *Array) Delete(ctx context.Context, key string) (retErr error) {
	clean, err := cleanKey(key)
	if err != nil {
		return err
	}
	key = clean
	mu := a.lock(key)
	mu.Lock()
	defer mu.Unlock()
	mutation, err := a.beginMutation(ctx, key, false)
	if err != nil {
		return err
	}
	defer func() { retErr = errors.Join(retErr, mutation.release(ctx)) }()
	record, err := a.readRecordForMutation(ctx, key)
	if err != nil {
		return err
	}
	wasDeleted := record.deleted
	record.deleted = true
	// Tombstones survive unavailable/stale members; a successful delete cannot
	// be resurrected by later falling back to an old commit record.
	if err := a.replicateRecord(ctx, record, true); err != nil {
		return err
	}
	cleanupErr := a.parallel(a.members(key), func(pos, index int) error {
		err := a.options.Members[index].Backend.Delete(ctx, record.partKey(pos))
		if errors.Is(err, ErrNotFound) {
			return nil
		}
		return err
	})
	if wasDeleted {
		return errors.Join(ErrNotFound, cleanupErr)
	}
	return cleanupErr
}

func (a *Array) List(ctx context.Context, prefix string) ([]Object, error) {
	if err := validateObjectPrefix(prefix); err != nil {
		return nil, err
	}
	// List is a maintenance operation. Merge all available record inventories;
	// chunks and backups are exposed as logical objects, never physical pieces.
	keys := make(map[string]bool)
	available := make([]bool, len(a.options.Members)/a.width)
	for index, member := range a.options.Members {
		// A newly created empty replacement is not a valid inventory. Counting
		// it could silently hide all objects from a lost RAID0/10/50/60 group.
		if err := a.checkMember(ctx, index); err != nil {
			continue
		}
		objects, err := member.Backend.List(ctx, arrayPrefix+"objects/")
		if err != nil {
			continue
		}
		available[index/a.width] = true
		for _, object := range objects {
			r, err := member.Backend.Get(ctx, object.Key)
			if err != nil {
				return nil, err
			}
			data, err := io.ReadAll(io.LimitReader(contextReader{ctx, r}, 64<<10))
			closeErr := r.Close()
			if err != nil {
				return nil, err
			}
			if closeErr != nil {
				return nil, closeErr
			}
			record, err := a.parseRecord(data, "")
			if err != nil {
				return nil, err
			}
			if arrayRecordKey(record.key) != object.Key {
				return nil, ErrArrayLayout
			}
			if strings.HasPrefix(record.key, prefix) {
				keys[record.key] = true
			}
		}
	}
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	for _, found := range available {
		if !found {
			return nil, ErrArrayUnavailable
		}
	}
	objects := make([]Object, 0, len(keys))
	for key := range keys {
		record, err := a.readRecord(ctx, key)
		if err != nil {
			return nil, err
		}
		if !record.deleted {
			objects = append(objects, record.object())
		}
	}
	sort.Slice(objects, func(i, j int) bool { return objects[i].Key < objects[j].Key })
	return objects, nil
}

// Repair verifies the logical object, reconstructs missing/corrupt parts, and
// restores the selected group's member identities and commit records. Member
// configuration/IDs must match the original array; this does not reshape it.
func (a *Array) Repair(ctx context.Context, key string) error {
	return a.repairWithSkip(ctx, key, nil)
}

// repairWithSkip is the tolerant-rebuild form of Repair. A non-nil skip set
// names member IDs that the operator explicitly declared unavailable: their
// initialization, part and record writes are omitted, while every other member
// keeps the ordinary fail-closed behavior. The caller records the skipped IDs
// as pending repairs and must retry the same key once they are available.
func (a *Array) repairWithSkip(ctx context.Context, key string, skip map[string]struct{}) (retErr error) {
	clean, err := cleanKey(key)
	if err != nil {
		return err
	}
	key = clean
	mu := a.lock(key)
	mu.Lock()
	defer mu.Unlock()
	mutation, err := a.beginMutationSkipping(ctx, key, false, skip)
	if err != nil {
		return err
	}
	defer func() { retErr = errors.Join(retErr, mutation.release(ctx)) }()
	record, err := a.readRecordModeSkipping(ctx, key, true, skip)
	if err != nil {
		return err
	}
	if record.deleted {
		// Delete can fail after publishing its primary tombstone but before every
		// selected member receives it. Repair must converge that partial tombstone
		// before returning not-found; otherwise a later primary loss can expose an
		// older live record and resurrect the object.
		if skip != nil {
			if err := a.initializeRepairMembers(ctx, record.key, skip); err != nil {
				return err
			}
		}
		if err := a.replicateRecordSkipping(ctx, record, true, skip); err != nil {
			return err
		}
		return ErrNotFound
	}
	source, err := a.decodeSkipping(ctx, record, skip)
	if err != nil {
		return err
	}
	defer source.Close()
	input, err := a.spool(ctx, source, record.size)
	if err != nil {
		return err
	}
	defer input.Close()
	rebuilt, parts, err := a.encode(ctx, key, input)
	if err != nil {
		return err
	}
	defer closeArrayFiles(parts)
	rebuilt.modified = record.modified
	if !bytes.Equal(rebuilt.marshal(), record.marshal()) {
		return errors.New("reconstructed array layout differs")
	}
	if err := a.parallel(a.members(key), func(pos, index int) error {
		if a.repairMemberSkipped(index, skip) {
			return nil
		}
		if err := a.initializeMember(ctx, index); err != nil {
			return err
		}
		return a.options.Members[index].Backend.Put(ctx, record.partKey(pos), io.NewSectionReader(parts[pos].File, 0, record.partSize), record.partSize)
	}); err != nil {
		return err
	}
	return a.replicateRecordSkipping(ctx, record, true, skip)
}

var _ Backend = (*Array)(nil)
var _ ImmutablePutter = (*Array)(nil)
