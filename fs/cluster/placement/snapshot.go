package placement

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"time"

	bolt "go.etcd.io/bbolt"
)

// SnapshotLimits bound offline inspection independently of a running Store.
type SnapshotLimits struct {
	MaxBytes       int64
	MaxRecords     int
	MaxObjectBytes int64
}

type SnapshotInfo struct {
	Bytes           int64
	Records         int
	AppliedSequence uint64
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
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := s.routingError(); err != nil {
		return err
	}
	return s.db.View(func(tx *bolt.Tx) error {
		_, err := tx.WriteTo(snapshotWriter{ctx, w})
		return err
	})
}

func walkRecords(ctx context.Context, tx *bolt.Tx, validator *Store, maxRecords int, fn func(string, Record) error) (int, error) {
	format := tx.Bucket(formatBucket)
	objects := tx.Bucket(objectsBucket)
	if format == nil || objects == nil || tx.Bucket(volumesBucket) == nil || !bytes.Equal(format.Get([]byte("version")), []byte("compactfs-clusterstore-v2")) {
		return 0, errors.New("unsupported cluster index snapshot")
	}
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
// The callback must not modify this Store or retain borrowed transaction data.
func (s *Store) WalkRecords(ctx context.Context, fn func(string, Record) error) error {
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
	return inspectSnapshot(ctx, filename, limits, nil)
}

// WalkSnapshotRecords validates an offline image and streams its records. The
// source is opened read-only and remains unchanged on validation failure.
func WalkSnapshotRecords(ctx context.Context, filename string, limits SnapshotLimits, fn func(string, Record) error) error {
	_, err := inspectSnapshot(ctx, filename, limits, fn)
	return err
}

func inspectSnapshot(ctx context.Context, filename string, limits SnapshotLimits, fn func(string, Record) error) (info SnapshotInfo, err error) {
	defer func() {
		if value := recover(); value != nil {
			err = fmt.Errorf("corrupt cluster index snapshot: %v", value)
		}
	}()
	limits, err = snapshotLimits(limits)
	if err != nil {
		return info, err
	}
	stat, err := os.Stat(filename)
	if err != nil {
		return info, err
	}
	if !stat.Mode().IsRegular() || stat.Size() > limits.MaxBytes {
		return info, errors.New("cluster index image exceeds snapshot limit or is not a regular file")
	}
	info.Bytes = stat.Size()
	if err := ctx.Err(); err != nil {
		return info, err
	}
	db, err := bolt.Open(filename, 0600, &bolt.Options{ReadOnly: true, Timeout: time.Second})
	if err != nil {
		return info, err
	}
	defer db.Close()
	err = db.View(func(tx *bolt.Tx) error {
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
		marker := tx.Bucket(formatBucket).Get([]byte("authority-sequence"))
		if len(marker) == 0 {
			return nil
		}
		if len(marker) != 8 {
			return errors.New("invalid cluster index authority sequence")
		}
		info.AppliedSequence = binary.BigEndian.Uint64(marker)
		return nil
	})
	return info, err
}
