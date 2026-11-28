package authority

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"path/filepath"
	"time"

	bolt "go.etcd.io/bbolt"
)

const maxMigrationFenceBytes = int64(64 << 10)

// ReadMigrationFence reads one durable source fence without opening an
// Authority runtime. InstallMigrationFence persists the record only after its
// engine-specific quorum barrier, so an exact match is the offline source
// quorum/fencing evidence a migration executor can bind to its manifest.
func ReadMigrationFence(directory, id string) (MigrationFence, error) {
	var fence MigrationFence
	if !migrationIDPattern.MatchString(id) {
		return fence, fmt.Errorf("%w: invalid migration fence id", ErrMigrationMismatch)
	}
	directory, err := filepath.Abs(directory)
	if err != nil || directory == "." || directory == string(filepath.Separator) {
		return fence, fmt.Errorf("%w: invalid Authority fence directory", ErrMigrationMismatch)
	}
	if err := rejectAuthorityMigrationPathSymlinks(directory); err != nil {
		return fence, fmt.Errorf("%w: Authority fence directory: %v", ErrMigrationMismatch, err)
	}
	db, err := bolt.Open(filepath.Join(directory, filename), 0600, &bolt.Options{ReadOnly: true, Timeout: time.Second})
	if err != nil {
		return fence, fmt.Errorf("%w: open Authority fence database: %v", ErrMigrationMismatch, err)
	}
	var raw []byte
	viewErr := db.View(func(tx *bolt.Tx) error {
		bucket := tx.Bucket(migrationFenceBucket)
		if bucket == nil {
			return ErrFenceRequired
		}
		body := bucket.Get(migrationFenceKey)
		if len(body) == 0 {
			return ErrFenceRequired
		}
		if int64(len(body)) > maxMigrationFenceBytes {
			return fmt.Errorf("%w: migration fence exceeds size limit", ErrMigrationMismatch)
		}
		raw = append([]byte(nil), body...)
		return nil
	})
	closeErr := db.Close()
	if err := errors.Join(viewErr, closeErr); err != nil {
		return fence, err
	}
	if err := decodeDurableMigrationFence(raw, &fence); err != nil {
		return fence, err
	}
	if fence.MigrationID != id {
		return MigrationFence{}, fmt.Errorf("%w: durable migration fence id differs", ErrMigrationMismatch)
	}
	return fence, nil
}

func decodeDurableMigrationFence(raw []byte, fence *MigrationFence) error {
	if len(raw) == 0 {
		return fmt.Errorf("%w: empty migration fence", ErrMigrationMismatch)
	}
	if err := rejectDuplicateJSONKeys(raw); err != nil {
		return fmt.Errorf("%w: migration fence: %v", ErrMigrationMismatch, err)
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(fence); err != nil {
		return fmt.Errorf("%w: decode migration fence: %v", ErrMigrationMismatch, err)
	}
	if err := decoder.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		return fmt.Errorf("%w: migration fence has trailing data", ErrMigrationMismatch)
	}
	if err := fence.validate(); err != nil {
		return err
	}
	canonical, err := json.Marshal(fence)
	if err != nil || !bytes.Equal(raw, canonical) {
		return fmt.Errorf("%w: migration fence is not canonical JSON", ErrMigrationMismatch)
	}
	return nil
}
