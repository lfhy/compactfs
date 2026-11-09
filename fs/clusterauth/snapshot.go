package clusterauth

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"os"
	"path/filepath"
	"time"

	"github.com/lfhy/compactfs/fs/cluster"
	"github.com/lfhy/compactfs/utils"
	"github.com/zeebo/xxh3"
	bolt "go.etcd.io/bbolt"
)

var snapshotMagic = [8]byte{'C', 'P', 'F', 'S', 'A', 'U', 'T', 2}

const maxSnapshotSize int64 = 1 << 30

type contextReader struct {
	ctx context.Context
	r   io.Reader
}

func (r contextReader) Read(p []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	return r.r.Read(p)
}

type contextWriter struct {
	ctx context.Context
	w   io.Writer
}

func (w contextWriter) Write(p []byte) (int, error) {
	if err := w.ctx.Err(); err != nil {
		return 0, err
	}
	return w.w.Write(p)
}

// Snapshot streams a consistent database image including secrets, tombstones,
// revocations and the applied sequence. The caller owns and protects the writer.
// A checksum detects accidental damage; this is not an untrusted import format.
func (s *Server) Snapshot(ctx context.Context, w io.Writer) error {
	if s.closed.Load() {
		return cluster.Error(cluster.CodeUnavailable, "Auth closed")
	}
	return snapshotDB(ctx, s.db, w)
}

// SnapshotFile exclusively opens an offline identity database. It neither seeds
// JSON identities nor changes authority generation. A running Auth owns the
// exclusive lock, so an operator must stop it before using this helper.
func SnapshotFile(ctx context.Context, path string, w io.Writer) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := rejectSymlinks(path); err != nil {
		return err
	}
	db, err := bolt.Open(path, 0600, &bolt.Options{ReadOnly: true, Timeout: 100 * time.Millisecond})
	if err != nil {
		return err
	}
	defer db.Close()
	return snapshotDB(ctx, db, w)
}

func snapshotDB(ctx context.Context, db *bolt.DB, w io.Writer) error {
	if w == nil {
		return errors.New("Auth snapshot writer required")
	}
	return db.View(func(tx *bolt.Tx) error {
		if _, err := readSnapshot(tx); err != nil {
			return err
		}
		if tx.Size() <= 0 || tx.Size() > maxSnapshotSize {
			return errors.New("Auth snapshot exceeds image size limit")
		}
		out := contextWriter{ctx, w}
		if _, err := out.Write(snapshotMagic[:]); err != nil {
			return err
		}
		if err := binary.Write(out, binary.BigEndian, uint64(tx.Size())); err != nil {
			return err
		}
		hash := xxh3.New128()
		written, err := tx.WriteTo(io.MultiWriter(out, hash))
		if err != nil {
			return err
		}
		if written != tx.Size() {
			return errors.New("incomplete Auth snapshot")
		}
		_, err = out.Write(hash.Sum(nil))
		return err
	})
}

// Restore creates a new database without replacing any existing target. Disaster
// recovery must use a strictly newer epoch and a different incarnation; the
// generation in an old backup can never be activated directly by this API.
func Restore(ctx context.Context, r io.Reader, path string, identity cluster.Config) error {
	return restore(ctx, r, path, identity, false)
}

// ReplicaRestoreExactGeneration bootstraps a fresh, fenced standby at exactly
// the snapshot generation. It must not be used as disaster promotion: the caller
// must keep the new replica fenced until normal authority replay/registration.
func ReplicaRestoreExactGeneration(ctx context.Context, r io.Reader, path string, identity cluster.Config) error {
	return restore(ctx, r, path, identity, true)
}

func restore(ctx context.Context, r io.Reader, path string, identity cluster.Config, replica bool) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := identity.Validate(); err != nil {
		return err
	}
	if identity.Role != "auth" || identity.NodeID != NodeID || path == "" || r == nil {
		return errors.New("Auth identity, snapshot and new destination required")
	}
	path, err := filepath.Abs(path)
	if err != nil {
		return err
	}
	if _, err := os.Lstat(path); !errors.Is(err, os.ErrNotExist) {
		if err == nil {
			err = os.ErrExist
		}
		return err
	}
	if err := rejectSymlinks(filepath.Dir(path)); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	if err := utils.MkdirAll(filepath.Dir(path), 0700); err != nil {
		return err
	}
	if err := rejectSymlinks(filepath.Dir(path)); err != nil {
		return err
	}
	file, err := os.CreateTemp(filepath.Dir(path), ".auth-restore-*")
	if err != nil {
		return err
	}
	temporary := file.Name()
	defer os.Remove(temporary)
	reader := contextReader{ctx, r}
	var magic [8]byte
	if _, err = io.ReadFull(reader, magic[:]); err == nil && magic != snapshotMagic {
		err = errors.New("unsupported Auth snapshot format")
	}
	var size uint64
	if err == nil {
		err = binary.Read(reader, binary.BigEndian, &size)
	}
	if err == nil && (size < 4096 || size > uint64(maxSnapshotSize)) {
		err = errors.New("invalid Auth snapshot size")
	}
	hash := xxh3.New128()
	if err == nil {
		_, err = io.CopyN(io.MultiWriter(file, hash), reader, int64(size))
	}
	var checksum [16]byte
	if err == nil {
		_, err = io.ReadFull(reader, checksum[:])
	}
	if err == nil && !bytes.Equal(checksum[:], hash.Sum(nil)) {
		err = errors.New("Auth snapshot checksum mismatch")
	}
	if err == nil {
		var extra [1]byte
		n, end := reader.Read(extra[:])
		if n != 0 || end != io.EOF {
			err = errors.New("trailing Auth snapshot data")
		}
	}
	if err == nil {
		err = file.Sync()
	}
	err = errors.Join(err, file.Close())
	if err != nil {
		return err
	}
	db, err := bolt.Open(temporary, 0600, &bolt.Options{Timeout: 100 * time.Millisecond})
	if err != nil {
		return err
	}
	err = db.Update(func(tx *bolt.Tx) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		snapshot, err := readSnapshot(tx)
		if err != nil {
			return err
		}
		old := snapshot.header.Generation
		if old.ClusterID != identity.ClusterID || snapshot.header.MetaNodeID != identity.MetaNodeID {
			return errors.New("Auth snapshot belongs to another cluster or metadata service")
		}
		if replica {
			if old.Epoch != identity.AuthEpoch || old.Incarnation != identity.Incarnation {
				return errors.New("replica restore requires the exact snapshot generation")
			}
		} else {
			if identity.AuthEpoch <= old.Epoch || identity.Incarnation == old.Incarnation || identity.Incarnation == "" {
				return errors.New("Auth disaster restore requires a higher epoch and new incarnation")
			}
			snapshot.header.Generation.Epoch = identity.AuthEpoch
			snapshot.header.Generation.Incarnation = identity.Incarnation
			if err := putRecord(tx.Bucket(metaBucket), headerKey, snapshot.header); err != nil {
				return err
			}
		}
		// Validate the complete revocation stream, not only active identity records.
		var last uint64
		if err := tx.Bucket(revocationBucket).ForEach(func(k, v []byte) error {
			var entry Revocation
			if err := decodeRecord(v, &entry); err != nil {
				return err
			}
			if entry.Sequence != last+1 || !bytes.Equal(k, sequenceKey(entry.Sequence)) || entry.AK == "" || entry.Revision == 0 {
				return errors.New("invalid Auth revocation history")
			}
			last = entry.Sequence
			return nil
		}); err != nil {
			return err
		}
		var sequence uint64
		if data := tx.Bucket(metaBucket).Get(revocationKey); data != nil {
			if err := decodeRecord(data, &sequence); err != nil {
				return err
			}
		}
		if last != sequence {
			return errors.New("incomplete Auth revocation history")
		}
		return nil
	})
	if err == nil {
		err = db.Sync()
	}
	err = errors.Join(err, db.Close())
	if err != nil {
		return err
	}
	if err = ctx.Err(); err != nil {
		return err
	}
	// Link is an atomic no-replace publication, including racing/symlink targets.
	if err := os.Link(temporary, path); err != nil {
		return err
	}
	return utils.SyncDir(filepath.Dir(path))
}

func rejectSymlinks(path string) error {
	absolute, err := filepath.Abs(path)
	if err != nil {
		return err
	}
	for current := absolute; ; current = filepath.Dir(current) {
		stat, err := os.Lstat(current)
		if err != nil {
			if !errors.Is(err, os.ErrNotExist) {
				return err
			}
		} else if stat.Mode()&os.ModeSymlink != 0 {
			return errors.New("Auth state path cannot contain symbolic links")
		}
		parent := filepath.Dir(current)
		if parent == current {
			return nil
		}
	}
}
