package placement

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"hash"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"

	bolt "go.etcd.io/bbolt"
)

const snapshotLogicalFingerprintDomain = "compactfs-placement-snapshot-logical-v1"

func validateSnapshotStorageIdentity(label, identity string) error {
	if identity == "" || len(identity) > 64<<10 {
		return fmt.Errorf("%s storage identity must be non-empty and at most 64 KiB", label)
	}
	return nil
}

func snapshotExpectationIdentities(expected SnapshotExpectation) (source, local string, err error) {
	local = expected.StorageIdentity
	if err = validateSnapshotStorageIdentity("cluster index snapshot local", local); err != nil {
		return "", "", err
	}
	source = expected.SourceStorageIdentity
	if source == "" {
		source = local
	}
	if err = validateSnapshotStorageIdentity("cluster index snapshot source", source); err != nil {
		return "", "", err
	}
	if expected.Bytes < 0 || expected.Bytes > 1<<40 || (expected.Bytes == 0) != (expected.SHA256 == "") {
		return "", "", errors.New("cluster index snapshot Bytes and SHA256 must be supplied together and bounded")
	}
	if expected.SHA256 != "" {
		digest, decodeErr := hex.DecodeString(expected.SHA256)
		if decodeErr != nil || len(digest) != sha256.Size {
			return "", "", errors.New("cluster index snapshot expectation requires a SHA256 digest")
		}
	}
	return source, local, nil
}

func writeSnapshotLogicalField(dst hash.Hash, value []byte) {
	var length [8]byte
	binary.BigEndian.PutUint64(length[:], uint64(len(value)))
	_, _ = dst.Write(length[:])
	_, _ = dst.Write(value)
}

// snapshotLogicalFingerprintTx hashes the complete validated logical bbolt
// state while deliberately excluding only format/storage-identity. Physical
// page layout, free pages and both bbolt meta pages are not part of the result.
// Callers must run snapshotMetadata and walkRecords in the same transaction
// first; using this digest as an alternative to those checks is invalid.
func snapshotLogicalFingerprintTx(ctx context.Context, tx *bolt.Tx) (string, error) {
	digest := sha256.New()
	_, _ = digest.Write([]byte(snapshotLogicalFingerprintDomain))
	for _, name := range [][]byte{formatBucket, objectsBucket, volumesBucket} {
		bucket := tx.Bucket(name)
		if bucket == nil {
			return "", errors.New("cluster index snapshot logical fingerprint is missing a bucket")
		}
		writeSnapshotLogicalField(digest, []byte("bucket"))
		writeSnapshotLogicalField(digest, name)
		if err := bucket.ForEach(func(key, value []byte) error {
			if err := ctx.Err(); err != nil {
				return err
			}
			if bytes.Equal(name, formatBucket) && bytes.Equal(key, []byte("storage-identity")) {
				return nil
			}
			writeSnapshotLogicalField(digest, []byte("key"))
			writeSnapshotLogicalField(digest, key)
			writeSnapshotLogicalField(digest, []byte("value"))
			writeSnapshotLogicalField(digest, value)
			return nil
		}); err != nil {
			return "", err
		}
	}
	return hex.EncodeToString(digest.Sum(nil)), nil
}

// rebaseSnapshotStorageIdentity changes exactly one marker in a private,
// already validated staging image. The caller must inspect the same file again
// and compare its logical fingerprint before publishing it.
func rebaseSnapshotStorageIdentity(ctx context.Context, filename, source, local string) (err error) {
	if err = ctx.Err(); err != nil {
		return err
	}
	if err = validateSnapshotStorageIdentity("cluster index snapshot source", source); err != nil {
		return err
	}
	if err = validateSnapshotStorageIdentity("cluster index snapshot local", local); err != nil {
		return err
	}
	if source == local {
		return nil
	}
	db, err := bolt.Open(filename, 0600, &bolt.Options{Timeout: time.Second})
	if err != nil {
		return err
	}
	closeDB := func() error { return db.Close() }
	err = db.Update(func(tx *bolt.Tx) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		format := tx.Bucket(formatBucket)
		if format == nil || !bytes.Equal(format.Get([]byte("version")), []byte("compactfs-clusterstore-v2")) {
			return errors.New("cluster index snapshot staging format changed before identity rebase")
		}
		if err := validateSnapshotSchema(tx, format); err != nil {
			return err
		}
		if persisted := format.Get([]byte("storage-identity")); string(persisted) != source {
			return fmt.Errorf("cluster index snapshot staging identity %q expected source %q", persisted, source)
		}
		return format.Put([]byte("storage-identity"), []byte(local))
	})
	if err != nil {
		return errors.Join(err, closeDB())
	}
	if err = db.Sync(); err != nil {
		return errors.Join(err, closeDB())
	}
	file, err := os.CreateTemp(filepath.Dir(filename), ".placement-rebase-*")
	if err != nil {
		return errors.Join(err, closeDB())
	}
	rebasePath := file.Name()
	renamed := false
	fileClosed := false
	defer func() {
		var fileErr error
		if !fileClosed {
			fileErr = file.Close()
		}
		if !renamed {
			_ = os.Remove(rebasePath)
		}
		err = errors.Join(err, fileErr)
	}()
	err = db.View(func(tx *bolt.Tx) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		written, writeErr := tx.WriteTo(file)
		if writeErr == nil && written != tx.Size() {
			return errors.New("incomplete cluster index snapshot identity rebase")
		}
		return writeErr
	})
	if err == nil {
		err = file.Sync()
	}
	err = errors.Join(err, closeDB())
	if err == nil {
		err = file.Close()
	}
	fileClosed = true
	if err != nil {
		return err
	}
	if err = os.Rename(rebasePath, filename); err != nil {
		return err
	}
	renamed = true
	return nil
}

// VerifySnapshotRebase reopens and independently verifies a local candidate
// against the complete, already-bound source stream. The source Bytes/SHA256
// bind the Authority domain payload; the returned SnapshotInfo describes the
// final local candidate bytes and its SHA256. Source and local storage
// identities must be supplied independently. Both images must name the exact
// applied cut and have equal logical fingerprints; only
// format/storage-identity may differ. This verification never trusts the
// installer's returned metadata and never publishes or mutates the candidate.
func VerifySnapshotRebase(ctx context.Context, source []byte, candidate string, expected SnapshotExpectation, limits SnapshotLimits) (info SnapshotInfo, err error) {
	if err = ctx.Err(); err != nil {
		return info, err
	}
	sourceIdentity, localStorageIdentity, err := snapshotExpectationIdentities(expected)
	if err != nil {
		return info, err
	}
	expectedBytes := SnapshotExpectation{
		AppliedSequence: expected.AppliedSequence, StorageIdentity: localStorageIdentity,
		SourceStorageIdentity: sourceIdentity, Bytes: expected.Bytes, SHA256: expected.SHA256,
	}
	if err = validateSnapshotExpectation(expectedBytes); err != nil {
		return info, err
	}
	limits, err = explicitSnapshotLimits(limits)
	if err != nil {
		return info, err
	}
	if expected.Bytes <= 0 || expected.Bytes > limits.MaxBytes || int64(len(source)) != expected.Bytes {
		return info, fmt.Errorf("placement snapshot source size %d does not match expectation %d", len(source), expected.Bytes)
	}
	sourceDigest := sha256.Sum256(source)
	if !strings.EqualFold(hex.EncodeToString(sourceDigest[:]), expected.SHA256) {
		return info, errors.New("placement snapshot source SHA256 does not match expectation")
	}
	if strings.TrimSpace(candidate) == "" {
		return info, errors.New("placement snapshot candidate path required")
	}
	candidate = filepath.Clean(candidate)
	staged, err := os.Lstat(candidate)
	if err != nil {
		return info, err
	}
	if staged.Mode()&os.ModeSymlink != 0 || !staged.Mode().IsRegular() || staged.Size() <= 0 || staged.Size() > limits.MaxBytes {
		return info, errors.New("placement snapshot candidate must be a bounded regular non-symlink file")
	}

	sourceFile, err := os.CreateTemp("", ".compactfs-placement-source-verify-*")
	if err != nil {
		return info, err
	}
	sourcePath := sourceFile.Name()
	defer os.Remove(sourcePath)
	for offset := 0; offset < len(source); {
		if err = ctx.Err(); err != nil {
			_ = sourceFile.Close()
			return info, err
		}
		n, writeErr := sourceFile.Write(source[offset:])
		offset += n
		if writeErr != nil {
			err = errors.Join(writeErr, sourceFile.Close())
			return info, err
		}
		if n == 0 {
			err = errors.Join(io.ErrShortWrite, sourceFile.Close())
			return info, err
		}
	}
	if err = errors.Join(sourceFile.Sync(), sourceFile.Close()); err != nil {
		return info, err
	}
	sourceInfo, sourceFingerprint, err := inspectSnapshotWithFingerprint(ctx, sourcePath, limits, nil, true)
	if err != nil {
		return info, fmt.Errorf("inspect placement snapshot source: %w", err)
	}
	if sourceInfo.Bytes != expected.Bytes || sourceInfo.AppliedSequence != expected.AppliedSequence || sourceInfo.StorageIdentity != sourceIdentity {
		return info, fmt.Errorf("placement snapshot source metadata mismatch: info=%+v expected=%d/%d/%q",
			sourceInfo, expected.Bytes, expected.AppliedSequence, sourceIdentity)
	}

	info, candidateFingerprint, err := inspectSnapshotWithFingerprint(ctx, candidate, limits, nil, true)
	if err != nil {
		return info, fmt.Errorf("inspect placement snapshot candidate: %w", err)
	}
	if info.AppliedSequence != expected.AppliedSequence || info.StorageIdentity != localStorageIdentity {
		return info, fmt.Errorf("placement snapshot candidate metadata mismatch: info=%+v expected=%d/%q",
			info, expected.AppliedSequence, localStorageIdentity)
	}
	if sourceFingerprint == "" || candidateFingerprint == "" || sourceFingerprint != candidateFingerprint {
		return info, fmt.Errorf("%w: candidate logical %s source logical %s", ErrSnapshotMismatch, candidateFingerprint, sourceFingerprint)
	}
	if info.SHA256, err = snapshotFileSHA256(ctx, candidate, limits.MaxBytes); err != nil {
		return info, err
	}
	after, err := os.Lstat(candidate)
	if err != nil {
		return info, err
	}
	if after.Mode()&os.ModeSymlink != 0 || !os.SameFile(staged, after) {
		return info, errors.New("placement snapshot candidate changed during verification")
	}
	info.SourceStorageIdentity = sourceIdentity
	return info, nil
}

// snapshotFileSHA256 hashes one already validated physical staging image. The
// explicit size bound avoids reading beyond the snapshot limit if the private
// file is unexpectedly extended.
func snapshotFileSHA256(ctx context.Context, filename string, limit int64) (string, error) {
	if limit <= 0 {
		return "", errors.New("cluster index snapshot digest requires a positive limit")
	}
	file, err := os.Open(filename)
	if err != nil {
		return "", err
	}
	defer file.Close()
	stat, err := file.Stat()
	if err != nil {
		return "", err
	}
	if !stat.Mode().IsRegular() || stat.Size() > limit {
		return "", errors.New("cluster index snapshot staging exceeds the digest limit")
	}
	digest := sha256.New()
	buf := make([]byte, 64<<10)
	var total int64
	for {
		if err := ctx.Err(); err != nil {
			return "", err
		}
		n, readErr := file.Read(buf)
		if n > 0 {
			total += int64(n)
			if total > limit {
				return "", errors.New("cluster index snapshot staging grew beyond the digest limit")
			}
			_, _ = digest.Write(buf[:n])
		}
		if errors.Is(readErr, io.EOF) {
			break
		}
		if readErr != nil {
			return "", readErr
		}
	}
	if total != stat.Size() {
		return "", errors.New("cluster index snapshot staging changed during digest")
	}
	return hex.EncodeToString(digest.Sum(nil)), nil
}
