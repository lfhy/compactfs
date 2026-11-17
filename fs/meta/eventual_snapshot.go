package meta

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"

	"github.com/lfhy/compactfs/utils"
	"github.com/zeebo/xxh3"
)

const (
	MutationSnapshotVersion   = 1
	mutationSnapshotBucket    = "replica_snapshot_v1"
	mutationSnapshotMagic     = "CPFSMSNP"
	mutationSnapshotRecord    = byte(1)
	mutationSnapshotEnd       = byte(0)
	mutationSnapshotMaxRecord = uint64(13 + 65535 + nativeMaxKey + nativeMaxValue)
)

// MutationSnapshotLimits bounds both the stream and its private installation.
// Zero fields select 1 GiB, 1,000,000 records/decoded manifest slots, 4096 buckets,
// and one maximum native KV record. Nonzero values may raise aggregate limits;
// hard ceilings are 1 TiB, min(2^24, MaxInt/256) records/slots and 65536 business
// buckets. The record/slot ceiling also bounds decoder allocation arithmetic.
// a record can never exceed native's 65535-byte bucket, 1 MiB key and 64 MiB value.
// These are metadata bounds, independent of the 32 MiB mutation event limit.
type MutationSnapshotLimits struct {
	MaxBytes       int64
	MaxRecords     uint64
	MaxBuckets     int
	MaxRecordBytes uint64
}

// MutationSnapshotInfo identifies a complete canonical namespace image, not a
// placement/Auth checkpoint or a promotable Meta. Bytes includes the complete
// stream. XXH3 covers the header, records and footer counts/length, excluding
// only the final 16-byte digest. It provides integrity, not authentication.
type MutationSnapshotInfo struct {
	Version         int    `json:"version"`
	Domain          string `json:"domain"`
	HomeIncarnation string `json:"home_incarnation"`
	HomeEpoch       string `json:"home_epoch"`
	Sequence        uint64 `json:"sequence"`
	Records         uint64 `json:"records"`
	Bytes           uint64 `json:"bytes"`
	XXH3            string `json:"xxh3_128"`
}

// MutationSnapshotInstallResult distinguishes publication from its durability.
// An error after rename can leave Published=true, Durable=false. The caller must
// retain that destination and inspect/recover it, rather than retry over it.
type MutationSnapshotInstallResult struct {
	Info      MutationSnapshotInfo
	Published bool
	Durable   bool
}

func mutationSnapshotLimits(l MutationSnapshotLimits) (MutationSnapshotLimits, error) {
	if l.MaxBytes == 0 {
		l.MaxBytes = 1 << 30
	}
	if l.MaxRecords == 0 {
		l.MaxRecords = 1000000
	}
	if l.MaxBuckets == 0 {
		l.MaxBuckets = 4096
	}
	if l.MaxRecordBytes == 0 {
		l.MaxRecordBytes = mutationSnapshotMaxRecord
	}
	if l.MaxBytes < 1 || l.MaxBytes > 1<<40 || l.MaxRecords > min(uint64(1<<24), uint64(^uint(0)>>1)/256) || l.MaxBuckets < 1 || l.MaxBuckets > 65536 || l.MaxRecordBytes < 15 || l.MaxRecordBytes > mutationSnapshotMaxRecord {
		return l, fmt.Errorf("%w: invalid snapshot limits", ErrMutationSnapshot)
	}
	return l, nil
}

func validateMutationSnapshotHome(h HomeConfig) error {
	if h.Domain == "" || h.HomeIncarnation == "" || h.HomeEpoch == "" || !validEventToken(h.Domain, 128) || !validEventToken(h.HomeIncarnation, 256) || !validEventToken(h.HomeEpoch, 256) {
		return ErrHomeWriter
	}
	return nil
}

// CaptureMutationSnapshot writes a deterministic binary record stream from one
// consistent View, including that View's Home marker. The caller must exclude
// all writers for Sync through capture, stop exports and drain backend writes;
// this function alone is not an online checkpoint gate. Source and writer are
// borrowed and remain open. Source Sync failures also return ErrHomeUnavailable.
// Partial output is unusable and must be discarded on every error.
func CaptureMutationSnapshot(ctx context.Context, source Engine, expected HomeConfig, w io.Writer, limits MutationSnapshotLimits) (MutationSnapshotInfo, error) {
	var info MutationSnapshotInfo
	if err := validateMutationSnapshotHome(expected); err != nil {
		return info, err
	}
	l, err := mutationSnapshotLimits(limits)
	if err != nil {
		return info, err
	}
	if source == nil || w == nil {
		return info, ErrMutationSnapshot
	}
	syncer, ok := source.(Syncer)
	if !ok {
		return info, fmt.Errorf("%w: snapshot source needs Syncer", ErrMutationSnapshot)
	}
	if err := syncer.Sync(ctx); err != nil {
		return info, errors.Join(ErrHomeUnavailable, err)
	}
	stream := &mutationSnapshotWriter{ctx: ctx, writer: w, hash: xxh3.New(), max: uint64(l.MaxBytes)}
	err = source.View(ctx, func(tx ReadTx) error {
		marker, found, err := readHomePosition(tx, expected.Domain)
		if err != nil {
			return err
		}
		if !found || marker.HomeIncarnation != expected.HomeIncarnation || marker.HomeEpoch != expected.HomeEpoch {
			return ErrHomeEpoch
		}
		if err := tx.ForEach([]byte(homeSequenceBucket), nil, func(key, _ []byte) error {
			if string(key) != expected.Domain {
				return fmt.Errorf("%w: snapshot requires one Home domain per database", ErrMutationSnapshot)
			}
			return nil
		}); err != nil {
			return err
		}
		buckets, err := mutationSnapshotBuckets(tx, l)
		if err != nil {
			return err
		}
		if err := validateMutationSnapshotView(ctx, tx, buckets, l); err != nil {
			return err
		}
		info = MutationSnapshotInfo{Version: MutationSnapshotVersion, Domain: expected.Domain, HomeIncarnation: marker.HomeIncarnation, HomeEpoch: marker.HomeEpoch, Sequence: marker.Sequence}
		header := append([]byte(mutationSnapshotMagic), 0, 0, 0, MutationSnapshotVersion)
		header = appendEventString(header, info.Domain)
		header = appendEventString(header, info.HomeIncarnation)
		header = appendEventString(header, info.HomeEpoch)
		header = binary.BigEndian.AppendUint64(header, info.Sequence)
		if err := stream.write(header, true); err != nil {
			return err
		}
		for _, bucket := range buckets {
			if mutationSnapshotControlBucket(bucket) {
				continue
			}
			var previous []byte
			err := tx.ForEach(bucket, nil, func(key, value []byte) error {
				if len(previous) != 0 && bytes.Compare(previous, key) >= 0 {
					return fmt.Errorf("%w: unordered snapshot keys", ErrMutationSnapshot)
				}
				if err := mutationSnapshotRecordSize(bucket, key, value, l); err != nil {
					return err
				}
				if info.Records >= l.MaxRecords {
					return fmt.Errorf("%w: snapshot record limit", ErrMutationSnapshot)
				}
				var frame [13]byte
				frame[0] = mutationSnapshotRecord
				binary.BigEndian.PutUint32(frame[1:5], uint32(len(bucket)))
				binary.BigEndian.PutUint32(frame[5:9], uint32(len(key)))
				binary.BigEndian.PutUint32(frame[9:13], uint32(len(value)))
				for _, part := range [][]byte{frame[:], bucket, key, value} {
					if err := stream.write(part, true); err != nil {
						return err
					}
				}
				previous = append(previous[:0], key...)
				info.Records++
				return nil
			})
			if err != nil {
				return err
			}
		}
		info.Bytes = stream.bytes + 33
		footer := []byte{mutationSnapshotEnd}
		footer = binary.BigEndian.AppendUint64(footer, info.Records)
		footer = binary.BigEndian.AppendUint64(footer, info.Bytes)
		if err := stream.write(footer, true); err != nil {
			return err
		}
		digest := stream.hash.Sum128().Bytes()
		info.XXH3 = hex.EncodeToString(digest[:])
		return stream.write(digest[:], false)
	})
	if err != nil {
		return MutationSnapshotInfo{}, err
	}
	return info, nil
}

func mutationSnapshotRecordSize(bucket, key, value []byte, l MutationSnapshotLimits) error {
	if len(bucket) == 0 || len(bucket) > 65535 || len(key) == 0 || len(key) > nativeMaxKey || len(value) > nativeMaxValue || uint64(13+len(bucket)+len(key)+len(value)) > l.MaxRecordBytes {
		return fmt.Errorf("%w: snapshot record size", ErrMutationSnapshot)
	}
	return nil
}

func mutationSnapshotBuckets(tx ReadTx, l MutationSnapshotLimits) ([][]byte, error) {
	all, ok := tx.(BucketReadTx)
	if !ok {
		return nil, fmt.Errorf("%w: snapshot source needs bucket discovery", ErrMutationSnapshot)
	}
	var buckets [][]byte
	err := all.Buckets(func(bucket []byte) error {
		if len(bucket) == 0 || len(bucket) > 65535 {
			return fmt.Errorf("%w: snapshot bucket limit", ErrMutationSnapshot)
		}
		if mutationSnapshotControlBucket(bucket) {
			if bytes.HasPrefix(bucket, scopeBucketPrefix) {
				return fmt.Errorf("%w: scoped replication bookkeeping is not a single Home stream", ErrMutationSnapshot)
			}
			return nil
		}
		if len(buckets) >= l.MaxBuckets {
			return fmt.Errorf("%w: snapshot bucket limit", ErrMutationSnapshot)
		}
		buckets = append(buckets, bytes.Clone(bucket))
		return nil
	})
	if err != nil {
		return nil, err
	}
	sort.Slice(buckets, func(i, j int) bool { return bytes.Compare(buckets[i], buckets[j]) < 0 })
	for i := 1; i < len(buckets); i++ {
		if bytes.Equal(buckets[i-1], buckets[i]) {
			return nil, fmt.Errorf("%w: duplicate snapshot bucket", ErrMutationSnapshot)
		}
	}
	return buckets, nil
}

func mutationSnapshotControlBucket(bucket []byte) bool {
	logical := bucket
	if bytes.HasPrefix(bucket, scopeBucketPrefix) {
		tail := bucket[len(scopeBucketPrefix):]
		if len(tail) >= 2 {
			n := int(binary.BigEndian.Uint16(tail))
			if n > 0 && len(tail) > 2+n {
				logical = tail[2+n:]
			}
		}
	}
	switch string(logical) {
	case homeSequenceBucket, mutationOutboxBucket, mutationOutboxStateBucket, mutationAckBucket, mutationAppliedBucket, mutationReplicaBucket, mutationSnapshotBucket, mutationSnapshotOfferBucket, string(replicatedMarkerBucket):
		return true
	}
	return false
}

type mutationSnapshotWriter struct {
	ctx        context.Context
	writer     io.Writer
	hash       *xxh3.Hasher
	bytes, max uint64
}

func (s *mutationSnapshotWriter) write(p []byte, hashed bool) error {
	if err := s.ctx.Err(); err != nil {
		return err
	}
	if uint64(len(p)) > s.max-s.bytes {
		return fmt.Errorf("%w: snapshot byte limit", ErrMutationSnapshot)
	}
	n, err := s.writer.Write(p)
	if n < 0 || n > len(p) {
		return io.ErrShortWrite
	}
	if hashed {
		_, _ = s.hash.Write(p[:n])
	}
	s.bytes += uint64(n)
	if err == nil && n != len(p) {
		err = io.ErrShortWrite
	}
	return err
}

type mutationSnapshotReader struct {
	ctx        context.Context
	reader     io.Reader
	hash       *xxh3.Hasher
	bytes, max uint64
}

func (s *mutationSnapshotReader) read(n uint64, hashed bool) ([]byte, error) {
	if err := s.ctx.Err(); err != nil {
		return nil, err
	}
	if n > s.max-s.bytes || n > uint64(^uint(0)>>1) {
		return nil, fmt.Errorf("%w: snapshot byte limit", ErrMutationSnapshot)
	}
	p := make([]byte, int(n))
	read, err := io.ReadFull(contextReader{s.ctx, s.reader}, p)
	s.bytes += uint64(read)
	if hashed {
		_, _ = s.hash.Write(p[:read])
	}
	if err != nil {
		return nil, errors.Join(ErrMutationSnapshot, err)
	}
	return p, nil
}
func (s *mutationSnapshotReader) token(max uint64) (string, error) {
	length, err := s.read(2, true)
	if err != nil {
		return "", err
	}
	n := uint64(binary.BigEndian.Uint16(length))
	if n == 0 || n > max {
		return "", ErrMutationSnapshot
	}
	p, err := s.read(n, true)
	return string(p), err
}

type mutationSnapshotPublish func(stage, destination string) (published, durable bool, err error)

func publishMutationSnapshot(stage, destination string) (bool, bool, error) {
	_, published, err := installMetadata(stage, destination, false)
	return published, published && err == nil, err
}

// InstallMutationSnapshot builds and validates a private database, persists its
// replica cursor and receipt, then atomically publishes only a new destination.
// It never replaces an existing target or opens file/placement/Auth services.
// The caller holds destination's writer lock throughout installation and later
// startup. The reader is borrowed and is never closed. EOF is required after the
// checksum. Use Published/Durable even when err is non-nil.
func InstallMutationSnapshot(ctx context.Context, r io.Reader, expected HomeConfig, destination Options, limits MutationSnapshotLimits) (MutationSnapshotInstallResult, error) {
	return installMutationSnapshot(ctx, r, expected, destination, limits, publishMutationSnapshot)
}

func installMutationSnapshot(ctx context.Context, r io.Reader, expected HomeConfig, destination Options, limits MutationSnapshotLimits, publish mutationSnapshotPublish) (result MutationSnapshotInstallResult, err error) {
	if err = validateMutationSnapshotHome(expected); err != nil {
		return result, err
	}
	l, err := mutationSnapshotLimits(limits)
	if err != nil {
		return result, err
	}
	if r == nil || strings.TrimSpace(destination.Path) == "" {
		return result, ErrMutationSnapshot
	}
	destination.Path = filepath.Clean(destination.Path)
	if _, err = os.Lstat(destination.Path); err == nil {
		return result, os.ErrExist
	} else if !errors.Is(err, os.ErrNotExist) {
		return result, err
	}
	kind, err := destination.Kind()
	if err != nil {
		return result, err
	}
	if err = utils.MkdirAll(filepath.Dir(destination.Path), 0700); err != nil {
		return result, err
	}
	stage, err := os.MkdirTemp(filepath.Dir(destination.Path), ".compactfs-mutation-snapshot-*")
	if err != nil {
		return result, err
	}
	defer func() { err = errors.Join(err, os.RemoveAll(stage)) }()
	options := destination
	options.Path = filepath.Join(stage, "database")
	options.Engine = kind
	options.SyncPolicy = SyncNever
	base, err := Open(options)
	if err != nil {
		return result, err
	}
	defer func() {
		if base != nil {
			err = errors.Join(err, base.Close())
		}
	}()
	stream := &mutationSnapshotReader{ctx: ctx, reader: r, hash: xxh3.New(), max: uint64(l.MaxBytes)}
	info, err := readMutationSnapshot(ctx, stream, expected, base, l)
	if err != nil {
		return result, err
	}
	result.Info = info
	if err = validateMutationSnapshotEngine(ctx, base, l); err != nil {
		return result, err
	}
	encoded, err := json.Marshal(homeSequence{Version: MutationEventVersion, HomeIncarnation: info.HomeIncarnation, HomeEpoch: info.HomeEpoch, Sequence: info.Sequence})
	if err != nil {
		return result, err
	}
	receipt, err := json.Marshal(info)
	if err != nil {
		return result, err
	}
	if err = base.Update(ctx, func(tx Tx) error {
		if err := tx.Put([]byte(mutationReplicaBucket), []byte(info.Domain), encoded); err != nil {
			return err
		}
		return tx.Put([]byte(mutationSnapshotBucket), []byte(info.Domain), receipt)
	}); err != nil {
		return result, err
	}
	if err = base.(Syncer).Sync(ctx); err != nil {
		return result, err
	}
	closed := base
	base = nil
	if err = closed.Close(); err != nil {
		return result, err
	}
	base, err = Open(options)
	if err != nil {
		return result, err
	}
	got, found, err := ReadMutationSnapshotReceipt(ctx, base, info.Domain)
	if err != nil {
		return result, err
	}
	if !found || got != info {
		return result, ErrMutationSnapshot
	}
	if err = validateMutationSnapshotEngine(ctx, base, l); err != nil {
		return result, err
	}
	closed = base
	base = nil
	if err = closed.Close(); err != nil {
		return result, err
	}
	if err = ctx.Err(); err != nil {
		return result, err
	}
	result.Published, result.Durable, err = publish(options.Path, destination.Path)
	return result, err
}

type mutationSnapshotRecordValue struct{ bucket, key, value []byte }

func readMutationSnapshot(ctx context.Context, s *mutationSnapshotReader, expected HomeConfig, base Engine, l MutationSnapshotLimits) (info MutationSnapshotInfo, err error) {
	header, err := s.read(12, true)
	if err != nil {
		return info, err
	}
	if string(header[:8]) != mutationSnapshotMagic || binary.BigEndian.Uint32(header[8:]) != MutationSnapshotVersion {
		return info, ErrMutationSnapshot
	}
	info.Version = MutationSnapshotVersion
	if info.Domain, err = s.token(128); err != nil {
		return info, err
	}
	if info.HomeIncarnation, err = s.token(256); err != nil {
		return info, err
	}
	if info.HomeEpoch, err = s.token(256); err != nil {
		return info, err
	}
	sequence, err := s.read(8, true)
	if err != nil {
		return info, err
	}
	info.Sequence = binary.BigEndian.Uint64(sequence)
	if info.Domain != expected.Domain || info.HomeIncarnation != expected.HomeIncarnation || info.HomeEpoch != expected.HomeEpoch {
		return info, ErrHomeEpoch
	}
	var records []mutationSnapshotRecordValue
	var batchBytes int
	flush := func() error {
		if len(records) == 0 {
			return nil
		}
		err := base.Update(ctx, func(tx Tx) error {
			for _, record := range records {
				if err := tx.Put(record.bucket, record.key, record.value); err != nil {
					return err
				}
			}
			return nil
		})
		clear(records)
		records = records[:0]
		batchBytes = 0
		return err
	}
	var previousBucket, previousKey []byte
	buckets := 0
	for {
		tag, err := s.read(1, true)
		if err != nil {
			return info, err
		}
		if tag[0] == mutationSnapshotEnd {
			break
		}
		if tag[0] != mutationSnapshotRecord || info.Records >= l.MaxRecords {
			return info, ErrMutationSnapshot
		}
		lengths, err := s.read(12, true)
		if err != nil {
			return info, err
		}
		bn, kn, vn := uint64(binary.BigEndian.Uint32(lengths[:4])), uint64(binary.BigEndian.Uint32(lengths[4:8])), uint64(binary.BigEndian.Uint32(lengths[8:]))
		if bn == 0 || bn > 65535 || kn == 0 || kn > nativeMaxKey || vn > nativeMaxValue || 13+bn+kn+vn > l.MaxRecordBytes {
			return info, ErrMutationSnapshot
		}
		data, err := s.read(bn+kn+vn, true)
		if err != nil {
			return info, err
		}
		bucket, key, value := data[:int(bn)], data[int(bn):int(bn+kn)], data[int(bn+kn):]
		if mutationSnapshotControlBucket(bucket) {
			return info, fmt.Errorf("%w: snapshot contains replication bookkeeping", ErrMutationSnapshot)
		}
		cmp := bytes.Compare(previousBucket, bucket)
		if cmp > 0 || cmp == 0 && bytes.Compare(previousKey, key) >= 0 {
			return info, fmt.Errorf("%w: unordered snapshot records", ErrMutationSnapshot)
		}
		if cmp != 0 {
			buckets++
			if buckets > l.MaxBuckets {
				return info, ErrMutationSnapshot
			}
		}
		previousBucket = bytes.Clone(bucket)
		previousKey = bytes.Clone(key)
		records = append(records, mutationSnapshotRecordValue{bucket, key, value})
		batchBytes += len(data) + 72
		info.Records++
		if batchBytes >= 8<<20 {
			if err := flush(); err != nil {
				return info, err
			}
		}
	}
	footer, err := s.read(16, true)
	if err != nil {
		return info, err
	}
	info.Bytes = s.bytes + 16
	if binary.BigEndian.Uint64(footer[:8]) != info.Records || binary.BigEndian.Uint64(footer[8:]) != info.Bytes {
		return info, ErrMutationSnapshot
	}
	want := s.hash.Sum128().Bytes()
	digest, err := s.read(16, false)
	if err != nil {
		return info, err
	}
	if !bytes.Equal(digest, want[:]) {
		return info, fmt.Errorf("%w: snapshot checksum", ErrMutationSnapshot)
	}
	info.XXH3 = hex.EncodeToString(digest)
	var trailing [1]byte
	n, err := io.ReadFull(contextReader{ctx, s.reader}, trailing[:])
	if n != 0 || !errors.Is(err, io.EOF) {
		return info, errors.Join(ErrMutationSnapshot, err)
	}
	if err := flush(); err != nil {
		return info, err
	}
	return info, nil
}

// ReadMutationSnapshotReceipt reads the installed image identity. It does not
// Sync and cannot independently prove durability; an RPC advertiser must first
// complete the engine's Sync barrier. Subsequent S+1 mutations keep this receipt.
func ReadMutationSnapshotReceipt(ctx context.Context, base Engine, domain string) (info MutationSnapshotInfo, found bool, err error) {
	if base == nil || domain == "" || !validEventToken(domain, 128) {
		return info, false, ErrMutationSnapshot
	}
	err = base.View(ctx, func(tx ReadTx) error {
		data, err := tx.Get([]byte(mutationSnapshotBucket), []byte(domain))
		if errors.Is(err, ErrNotFound) {
			return nil
		}
		if err != nil {
			return err
		}
		if err := json.Unmarshal(data, &info); err != nil {
			return errors.Join(ErrMutationSnapshot, err)
		}
		if info.Version != MutationSnapshotVersion || info.Domain != domain || validateMutationSnapshotHome(HomeConfig{Domain: info.Domain, HomeIncarnation: info.HomeIncarnation, HomeEpoch: info.HomeEpoch}) != nil || info.Bytes < 33 || len(info.XXH3) != 32 {
			return ErrMutationSnapshot
		}
		if _, err := hex.DecodeString(info.XXH3); err != nil {
			return ErrMutationSnapshot
		}
		position, err := readReplicaPosition(tx, domain)
		if err != nil {
			return err
		}
		if position.HomeIncarnation != info.HomeIncarnation || position.HomeEpoch != info.HomeEpoch || position.Sequence < info.Sequence {
			return ErrMutationSnapshot
		}
		found = true
		return nil
	})
	return info, found, err
}
