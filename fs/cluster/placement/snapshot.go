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
	"io"
	"math"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/lfhy/compactfs/utils"
	bolt "go.etcd.io/bbolt"
)

// SnapshotLimits bound offline inspection independently of a running Store.
type SnapshotLimits struct {
	MaxBytes       int64
	MaxRecords     int
	MaxObjectBytes int64
}

type SnapshotInfo struct {
	Bytes                 int64
	Records               int
	AppliedSequence       uint64
	StorageIdentity       string
	SourceStorageIdentity string
	SHA256                string
	Published             bool
	Durable               bool
	publishedFile         os.FileInfo
}

// SnapshotExpectation binds an installed native image to the Authority cut it
// is restoring. The sequence is the placement-domain Applied watermark, not a
// Raft index or global sequence. StorageIdentity is the exact persisted
// format/storage-identity value expected on the destination, derived
// independently from local durable configuration rather than copied out of the
// candidate image. SourceStorageIdentity is the stream's persisted identity; an
// empty value means it is identical to StorageIdentity. A different source is
// accepted only by rebasing that one marker in private staging. Bytes and
// SHA256 optionally bind the exact source stream; both must be supplied
// together.
type SnapshotExpectation struct {
	AppliedSequence       uint64
	StorageIdentity       string
	SourceStorageIdentity string
	Bytes                 int64
	SHA256                string
}

func snapshotLimits(l SnapshotLimits) (SnapshotLimits, error) {
	if l.MaxBytes == 0 {
		l.MaxBytes = 1 << 30
	}
	if l.MaxRecords == 0 {
		l.MaxRecords = 100000
	}
	if l.MaxObjectBytes == 0 {
		l.MaxObjectBytes = 1 << 30
	}
	if l.MaxBytes < 1 || l.MaxRecords < 1 || l.MaxObjectBytes < 1 || l.MaxObjectBytes > 1<<30 {
		return l, errors.New("invalid cluster index snapshot limits")
	}
	return l, nil
}

func explicitSnapshotLimits(l SnapshotLimits) (SnapshotLimits, error) {
	if l.MaxBytes <= 0 || l.MaxRecords <= 0 || l.MaxObjectBytes <= 0 {
		return l, errors.New("cluster index snapshot limits must be explicit and positive")
	}
	return snapshotLimits(l)
}

func validateSnapshotExpectation(expected SnapshotExpectation) error {
	_, _, err := snapshotExpectationIdentities(expected)
	return err
}

func validateSnapshotParent(parent string) error {
	for current := parent; ; current = filepath.Dir(current) {
		info, err := os.Lstat(current)
		if err != nil {
			return err
		}
		if info.Mode()&os.ModeSymlink != 0 || !info.IsDir() {
			return errors.New("cluster index snapshot parent path must be an existing non-symlink directory tree")
		}
		if filepath.Dir(current) == current {
			return nil
		}
	}
}

func verifySnapshotStaging(path string, staged os.FileInfo) error {
	info, err := os.Lstat(path)
	if err != nil {
		return err
	}
	if info.Mode()&os.ModeSymlink != 0 || !info.Mode().IsRegular() || !os.SameFile(staged, info) {
		return errors.New("cluster index snapshot staging file was replaced")
	}
	return nil
}

type snapshotWriter struct {
	ctx context.Context
	w   io.Writer
}

func (w snapshotWriter) Write(p []byte) (int, error) {
	if err := w.ctx.Err(); err != nil {
		return 0, err
	}
	return w.w.Write(p)
}

// Snapshot writes one consistent native index image. The owner must also hold
// the unified authority checkpoint barrier when pairing it with namespace and
// authority images; an isolated index snapshot is not a cluster checkpoint.
func (s *Store) Snapshot(ctx context.Context, w io.Writer) error {
	if err := s.beginOperation(ctx); err != nil {
		return err
	}
	defer s.endOperation()
	return s.snapshot(ctx, w)
}

func (s *Store) snapshot(ctx context.Context, w io.Writer) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := s.routingError(); err != nil {
		return err
	}
	return s.db.View(func(tx *bolt.Tx) error {
		written, err := tx.WriteTo(snapshotWriter{ctx, w})
		if err == nil && written != tx.Size() {
			return errors.New("incomplete cluster index snapshot")
		}
		return err
	})
}

func walkRecords(ctx context.Context, tx *bolt.Tx, validator *Store, maxRecords int, fn func(string, Record) error) (int, error) {
	if _, _, err := snapshotMetadata(tx); err != nil {
		return 0, err
	}
	objects := tx.Bucket(objectsBucket)
	volumes, err := snapshotVolumes(ctx, tx, maxRecords)
	if err != nil {
		return 0, err
	}
	type usage struct {
		objects int
		bytes   int64
	}
	used := make(map[string]usage, len(volumes))
	count := 0
	err = objects.ForEach(func(key, value []byte) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		if count >= maxRecords {
			return ErrListLimit
		}
		namespace, _, err := splitScopedKey(string(key))
		if err != nil || len(value) == 0 || len(value) > 16<<10 {
			return errors.New("invalid cluster index snapshot record")
		}
		var record Record
		if err := json.Unmarshal(value, &record); err != nil {
			return err
		}
		if len(record.Replicas) != 0 {
			return errors.New("snapshot object duplicates volume replica membership")
		}
		if err := hydrateRecord(tx, &record); err != nil {
			return err
		}
		if err := validator.validateRecord(record); err != nil {
			return err
		}
		if namespace != record.Descriptor.NamespaceID {
			return errors.New("snapshot placement key and descriptor namespace mismatch")
		}
		volume, ok := volumes[record.DataVolumeID]
		if !ok || volume.NamespaceID != namespace {
			return errors.New("snapshot object references a missing or foreign data volume")
		}
		u := used[record.DataVolumeID]
		if record.Descriptor.EncodedSize > math.MaxInt64-u.bytes {
			return errors.New("snapshot data volume byte accounting overflow")
		}
		u.objects++
		u.bytes += record.Descriptor.EncodedSize
		used[record.DataVolumeID] = u
		count++
		if fn != nil {
			return fn(string(key), record)
		}
		return nil
	})
	if err == nil {
		for id, volume := range volumes {
			u := used[id]
			if volume.Objects != u.objects || volume.EncodedBytes != u.bytes {
				return count, errors.New("snapshot data volume accounting differs from its objects")
			}
		}
	}
	return count, err
}

// snapshotMetadata validates the fixed store schema, persisted identity and
// placement-domain replay marker before any caller consumes records.
func snapshotMetadata(tx *bolt.Tx) (sequence uint64, identity string, err error) {
	format := tx.Bucket(formatBucket)
	objects := tx.Bucket(objectsBucket)
	if format == nil || objects == nil || tx.Bucket(volumesBucket) == nil || !bytes.Equal(format.Get([]byte("version")), []byte("compactfs-clusterstore-v2")) {
		return 0, "", errors.New("unsupported cluster index snapshot")
	}
	if err := validateSnapshotSchema(tx, format); err != nil {
		return 0, "", err
	}
	id := format.Get([]byte("storage-identity"))
	if len(id) == 0 || len(id) > 64<<10 {
		return 0, "", errors.New("invalid cluster index storage identity")
	}
	marker := format.Get([]byte("authority-sequence"))
	if marker != nil {
		if len(marker) != 8 {
			return 0, "", errors.New("invalid cluster index authority sequence")
		}
		sequence = binary.BigEndian.Uint64(marker)
	}
	return sequence, string(id), nil
}

func validateSnapshotSchema(tx *bolt.Tx, format *bolt.Bucket) error {
	rootBuckets := 0
	if err := tx.ForEach(func(name []byte, _ *bolt.Bucket) error {
		if !bytes.Equal(name, formatBucket) && !bytes.Equal(name, objectsBucket) && !bytes.Equal(name, volumesBucket) {
			return errors.New("cluster index snapshot contains an unknown bucket")
		}
		rootBuckets++
		return nil
	}); err != nil {
		return err
	}
	if rootBuckets != 3 {
		return errors.New("cluster index snapshot schema is incomplete")
	}
	return format.ForEach(func(key, _ []byte) error {
		switch string(key) {
		case "version", "storage-identity", "authority-sequence":
			return nil
		default:
			return errors.New("cluster index snapshot contains an unknown format marker")
		}
	})
}

// snapshotVolumes reads the layout from this image's transaction, never the
// live Store's newer RAM routing table. Empty volumes are valid, but their
// accounting is checked together with object references by walkRecords.
func snapshotVolumes(ctx context.Context, tx *bolt.Tx, limit int) (map[string]DataVolume, error) {
	b := tx.Bucket(volumesBucket)
	if b == nil {
		return nil, errors.New("snapshot has no data volume table")
	}
	volumes := make(map[string]DataVolume)
	err := b.ForEach(func(key, value []byte) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		if len(volumes) >= limit {
			return ErrListLimit
		}
		var volume DataVolume
		if len(value) == 0 || len(value) > 16<<10 || json.Unmarshal(value, &volume) != nil || string(key) != volume.ID || validateVolume(volume) != nil {
			return errors.New("invalid snapshot data volume")
		}
		volumes[volume.ID] = volume
		return nil
	})
	return volumes, err
}

// WalkRecords visits bounded records without materializing the entire index.
// The callback must not re-enter or modify this Store, and must not retain
// borrowed transaction data.
func (s *Store) WalkRecords(ctx context.Context, fn func(string, Record) error) error {
	if err := s.beginOperation(ctx); err != nil {
		return err
	}
	defer s.endOperation()
	if err := s.routingError(); err != nil {
		return err
	}
	return s.db.View(func(tx *bolt.Tx) error {
		_, err := walkRecords(ctx, tx, s, s.cfg.MaxListEntries, fn)
		return err
	})
}

// CheckSnapshot checks pages, schema and every record in an offline image.
func CheckSnapshot(ctx context.Context, filename string, limits SnapshotLimits) (SnapshotInfo, error) {
	return inspectSnapshot(ctx, filename, limits, nil, false)
}

// WalkSnapshotRecords validates an offline image and streams its records. The
// source is opened read-only and remains unchanged on validation failure.
func WalkSnapshotRecords(ctx context.Context, filename string, limits SnapshotLimits, fn func(string, Record) error) error {
	_, err := inspectSnapshot(ctx, filename, limits, fn, false)
	return err
}

func inspectSnapshot(ctx context.Context, filename string, limits SnapshotLimits, fn func(string, Record) error, canonicalSize bool) (SnapshotInfo, error) {
	info, _, err := inspectSnapshotState(ctx, filename, limits, fn, canonicalSize, false)
	return info, err
}

func inspectSnapshotWithFingerprint(ctx context.Context, filename string, limits SnapshotLimits, fn func(string, Record) error, canonicalSize bool) (SnapshotInfo, string, error) {
	return inspectSnapshotState(ctx, filename, limits, fn, canonicalSize, true)
}

func inspectSnapshotState(ctx context.Context, filename string, limits SnapshotLimits, fn func(string, Record) error, canonicalSize, wantFingerprint bool) (info SnapshotInfo, fingerprint string, err error) {
	defer func() {
		if value := recover(); value != nil {
			err = fmt.Errorf("corrupt cluster index snapshot: %v", value)
		}
	}()
	limits, err = snapshotLimits(limits)
	if err != nil {
		return info, fingerprint, err
	}
	stat, err := os.Stat(filename)
	if err != nil {
		return info, fingerprint, err
	}
	if !stat.Mode().IsRegular() || stat.Size() > limits.MaxBytes {
		return info, fingerprint, errors.New("cluster index image exceeds snapshot limit or is not a regular file")
	}
	info.Bytes = stat.Size()
	if err := ctx.Err(); err != nil {
		return info, fingerprint, err
	}
	db, err := bolt.Open(filename, 0600, &bolt.Options{ReadOnly: true, Timeout: time.Second})
	if err != nil {
		return info, fingerprint, err
	}
	defer db.Close()
	err = db.View(func(tx *bolt.Tx) error {
		size := tx.Size()
		if info.Bytes < size {
			return errors.New("truncated cluster index snapshot")
		}
		if canonicalSize && info.Bytes != size {
			return errors.New("cluster index snapshot has trailing bytes")
		}
		var invalid error
		for checkErr := range tx.Check() {
			if invalid == nil {
				invalid = checkErr
			}
		}
		if invalid != nil {
			return invalid
		}
		validator := &Store{storeState: &storeState{cfg: Config{MaxObjectBytes: limits.MaxObjectBytes}}}
		info.Records, err = walkRecords(ctx, tx, validator, limits.MaxRecords, fn)
		if err != nil {
			return err
		}
		info.AppliedSequence, info.StorageIdentity, err = snapshotMetadata(tx)
		if err == nil && wantFingerprint {
			fingerprint, err = snapshotLogicalFingerprintTx(ctx, tx)
		}
		return nil
	})
	return info, fingerprint, err
}

// InstallSnapshot streams one canonical placement bbolt image into a private
// sibling staging file, validates the complete native state, then publishes it
// with an atomic no-replace hard link. The parent directory must already exist,
// be private to the restore owner, and contain no symlink components; this
// function never creates it or replaces an existing destination. The input is
// consumed but not closed. SourceStorageIdentity and StorageIdentity name the
// stream and destination identities respectively. If they differ, only the
// format/storage-identity marker is changed in private staging, after a full
// source validation and before a second full validation with the same logical
// fingerprint. SnapshotInfo.SHA256 describes the final published bytes; the
// caller's expected SHA256 continues to bind the source stream.
//
// On failure, only this call's staging file is removed. A successful return
// means the file and parent directory were synced. The caller must verify the
// outer Authority domain checksum (or supply expected Bytes/SHA256 to bind the
// whole stream): a canonical bbolt image has no whole-file checksum. If
// publication succeeds but a later cleanup or directory sync fails,
// Published=true and Durable=false remain in the result; destination may
// already exist and the outer restore intent must reconcile it instead of
// retrying blindly. A reader blocked in Read and bbolt's internal tx.Check scan
// are not force-interrupted; the reader must observe context cancellation.
func InstallSnapshot(ctx context.Context, r io.Reader, destination string, expected SnapshotExpectation, limits SnapshotLimits) (info SnapshotInfo, err error) {
	if err = ctx.Err(); err != nil {
		return info, err
	}
	if r == nil || destination == "" {
		return info, errors.New("cluster index snapshot reader and fresh destination required")
	}
	sourceIdentity, localStorageIdentity, err := snapshotExpectationIdentities(expected)
	if err != nil {
		return info, err
	}
	limits, err = explicitSnapshotLimits(limits)
	if err != nil {
		return info, err
	}
	destination, err = filepath.Abs(destination)
	if err != nil {
		return info, err
	}
	parent := filepath.Dir(destination)
	if err = validateSnapshotParent(parent); err != nil {
		return info, err
	}
	if _, err = os.Lstat(destination); !errors.Is(err, os.ErrNotExist) {
		if err == nil {
			err = os.ErrExist
		}
		return info, err
	}
	file, err := os.CreateTemp(parent, ".placement-install-*")
	if err != nil {
		return info, err
	}
	hash := sha256.New()
	temporary := file.Name()
	defer func() {
		if temporary != "" {
			if removeErr := os.Remove(temporary); removeErr != nil && !errors.Is(removeErr, os.ErrNotExist) {
				err = errors.Join(err, fmt.Errorf("remove cluster index staging: %w", removeErr))
			}
		}
	}()
	var total int64
	buf := make([]byte, 64<<10)
	emptyReads := 0
	for err == nil {
		if err = ctx.Err(); err != nil {
			break
		}
		readSize := len(buf)
		if remaining := limits.MaxBytes - total; remaining < int64(readSize) {
			readSize = int(remaining) + 1
		}
		var n int
		n, err = r.Read(buf[:readSize])
		if n > 0 {
			if int64(n) > limits.MaxBytes-total {
				err = errors.New("cluster index snapshot exceeds size limit")
				break
			}
			for written := 0; written < n; {
				var count int
				count, err = file.Write(buf[written:n])
				written += count
				if err != nil {
					break
				}
			}
			if err != nil {
				break
			}
			_, _ = hash.Write(buf[:n])
			total += int64(n)
			emptyReads = 0
		}
		if err != nil {
			if errors.Is(err, io.EOF) {
				err = nil
			}
			break
		}
		if n == 0 {
			emptyReads++
			if emptyReads >= 100 {
				err = io.ErrNoProgress
				break
			}
		}
	}
	if err == nil && total == 0 {
		err = errors.New("cluster index snapshot is empty")
	}
	digest := hex.EncodeToString(hash.Sum(nil))
	if err == nil && expected.Bytes != 0 && total != expected.Bytes {
		err = fmt.Errorf("cluster index snapshot size %d does not match expected %d", total, expected.Bytes)
	}
	if err == nil && expected.SHA256 != "" && !strings.EqualFold(digest, expected.SHA256) {
		err = errors.New("cluster index snapshot SHA256 does not match expectation")
	}
	var staged os.FileInfo
	if err == nil {
		err = file.Sync()
	}
	if err == nil {
		staged, err = file.Stat()
	}
	err = errors.Join(err, file.Close())
	if err != nil {
		return info, err
	}
	if err = verifySnapshotStaging(temporary, staged); err != nil {
		return info, err
	}
	if err = validateBoltSnapshot(ctx, temporary); err != nil {
		return info, err
	}
	if err = verifySnapshotStaging(temporary, staged); err != nil {
		return info, err
	}
	info, fingerprint, err := inspectSnapshotWithFingerprint(ctx, temporary, limits, nil, true)
	if err != nil {
		return info, err
	}
	info.SHA256 = digest
	info.SourceStorageIdentity = sourceIdentity
	if info.AppliedSequence != expected.AppliedSequence || info.StorageIdentity != sourceIdentity {
		return info, fmt.Errorf("cluster index snapshot does not match expected applied sequence and source storage identity: applied=%d source=%q", info.AppliedSequence, info.StorageIdentity)
	}
	if sourceIdentity != localStorageIdentity {
		if err = ctx.Err(); err != nil {
			return info, err
		}
		if err = verifySnapshotStaging(temporary, staged); err != nil {
			return info, err
		}
		if err = rebaseSnapshotStorageIdentity(ctx, temporary, sourceIdentity, localStorageIdentity); err != nil {
			return info, err
		}
		if staged, err = os.Lstat(temporary); err != nil {
			return info, err
		}
		if staged.Mode()&os.ModeSymlink != 0 || !staged.Mode().IsRegular() || staged.Mode().Perm() != 0600 {
			return info, errors.New("cluster index snapshot rebased staging is not a private regular file")
		}
		if err = verifySnapshotStaging(temporary, staged); err != nil {
			return info, err
		}
		if err = validateBoltSnapshot(ctx, temporary); err != nil {
			return info, err
		}
		if err = verifySnapshotStaging(temporary, staged); err != nil {
			return info, err
		}
		var rebasedFingerprint string
		info, rebasedFingerprint, err = inspectSnapshotWithFingerprint(ctx, temporary, limits, nil, true)
		if err != nil {
			return info, err
		}
		if info.AppliedSequence != expected.AppliedSequence || info.StorageIdentity != localStorageIdentity || rebasedFingerprint != fingerprint {
			return info, errors.New("cluster index snapshot identity rebase changed the logical cut or local identity")
		}
		info.SourceStorageIdentity = sourceIdentity
		if info.SHA256, err = snapshotFileSHA256(ctx, temporary, limits.MaxBytes); err != nil {
			return info, err
		}
	}
	if err = ctx.Err(); err != nil {
		return info, err
	}
	if err = verifySnapshotStaging(temporary, staged); err != nil {
		return info, err
	}
	// A hard link publishes the already complete inode atomically and fails if
	// any filesystem entry appears at the destination, including a racing one.
	if err = os.Link(temporary, destination); err != nil {
		return info, err
	}
	info.Published = true
	info.publishedFile = staged
	published, err := os.Stat(destination)
	if err != nil {
		return info, err
	}
	if !os.SameFile(staged, published) {
		return info, errors.New("cluster index snapshot destination was replaced during publication")
	}
	if err = os.Remove(temporary); err != nil {
		return info, err
	}
	temporary = ""
	if err = utils.SyncDir(parent); err != nil {
		return info, err
	}
	info.Durable = true
	return info, nil
}
