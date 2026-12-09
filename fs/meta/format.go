package meta

import (
	"context"
	"errors"
	"fmt"

	fsformat "github.com/lfhy/compactfs/fs/format"
)

const (
	formatBucket       = "format"
	formatKey          = "volume"
	backendIdentityKey = "backend_identity"
)

// EnsureBackendIdentity binds an array layout to the metadata independently of
// codec/chunk geometry. Cache hits must not hide a mistakenly selected array.
// Plain backends use an empty identity. Copies/backups preserve this record.
func EnsureBackendIdentity(ctx context.Context, engine Engine, identity string) error {
	if len(identity) > 1024 {
		return errors.New("backend identity too long")
	}
	err := engine.Update(ctx, func(tx Tx) error {
		old, err := tx.Get([]byte(formatBucket), []byte(backendIdentityKey))
		if err == nil {
			if string(old) != identity {
				return errors.New("backend array identity differs from volume; copy objects to migrate storage")
			}
			return nil
		}
		if !errors.Is(err, ErrNotFound) {
			return err
		}
		if identity != "" {
			hasChunks := false
			if err := tx.ForEach([]byte(chunksBucket), nil, func(_, _ []byte) error { hasChunks = true; return nil }); err != nil {
				return err
			}
			if hasChunks {
				return errors.New("existing chunk references have no array identity; storage migration is required")
			}
		}
		return tx.Put([]byte(formatBucket), []byte(backendIdentityKey), []byte(identity))
	})
	if err != nil {
		return err
	}
	if syncer, ok := engine.(Syncer); ok {
		return syncer.Sync(ctx)
	}
	return nil
}

// RebaseBackendIdentity replaces one exact source array identity with the
// destination-local identity after a namespace snapshot has been copied into a
// fresh file. A legacy namespace image may predate backend binding and carry no
// value; a present value must equal source exactly. It refuses any other drift,
// so it can only rewrite the one field that a path rebase is expected to
// change. The caller must still verify every other namespace record against the
// source payload.
func RebaseBackendIdentity(ctx context.Context, engine Engine, source, local string) error {
	if engine == nil {
		return errors.New("backend identity rebase requires engine")
	}
	if local == "" || source == local {
		return errors.New("backend identity rebase requires a non-empty local identity distinct from source")
	}
	if err := engine.Update(ctx, func(tx Tx) error {
		old, err := tx.Get([]byte(formatBucket), []byte(backendIdentityKey))
		switch {
		case err == nil && len(old) != 0:
			if source == "" || string(old) != source {
				return fmt.Errorf("backend identity %q differs from expected source %q", old, source)
			}
		case err == nil, errors.Is(err, ErrNotFound):
			// A legacy image without a binding is safe to bind locally.
		default:
			return fmt.Errorf("read backend identity for rebase: %w", err)
		}
		return tx.Put([]byte(formatBucket), []byte(backendIdentityKey), []byte(local))
	}); err != nil {
		return err
	}
	if syncer, ok := engine.(Syncer); ok {
		return syncer.Sync(ctx)
	}
	return nil
}

// ReadBackendIdentity reports the persisted array binding without creating or
// changing metadata. found is false for a volume which has not bound an array
// identity yet.
func ReadBackendIdentity(ctx context.Context, engine Engine) (identity string, found bool, err error) {
	if engine == nil {
		return "", false, errors.New("metadata engine is nil")
	}
	err = engine.View(ctx, func(view ReadTx) error {
		value, readErr := view.Get([]byte(formatBucket), []byte(backendIdentityKey))
		if errors.Is(readErr, ErrNotFound) {
			return nil
		}
		if readErr != nil {
			return readErr
		}
		identity, found = string(value), true
		return nil
	})
	return identity, found, err
}

// ErrLegacyVolume means chunk refs exist without the versioned volume-format
// marker. Such a volume cannot be assigned a chunk size or codec registry
// safely from current defaults.
var ErrLegacyVolume = errors.New("metadata predates versioned compactfs volume format")

// ReadFormat returns the structural format of an initialized volume. A new or
// legacy metadata engine reports found=false.
func ReadFormat(ctx context.Context, engine Engine) (volume fsformat.Volume, found bool, err error) {
	if engine == nil {
		return fsformat.Volume{}, false, errors.New("metadata engine is nil")
	}
	err = engine.View(ctx, func(view ReadTx) error {
		value, readErr := view.Get([]byte(formatBucket), []byte(formatKey))
		if errors.Is(readErr, ErrNotFound) {
			return nil
		}
		if readErr != nil {
			return readErr
		}
		if decodeErr := volume.UnmarshalBinary(value); decodeErr != nil {
			return fmt.Errorf("decode volume format: %w", decodeErr)
		}
		found = true
		return nil
	})
	return volume, found, err
}

// EnsureFormat creates the volume-format record once and verifies every later
// open against it. The metadata writer lock must already be held. A missing
// marker with existing chunks is rejected instead of guessing their geometry.
func EnsureFormat(ctx context.Context, engine Engine, expected fsformat.Volume) (fsformat.Volume, error) {
	if engine == nil {
		return fsformat.Volume{}, errors.New("metadata engine is nil")
	}
	if err := expected.Validate(); err != nil {
		return fsformat.Volume{}, err
	}
	var stored fsformat.Volume
	if err := engine.Update(ctx, func(tx Tx) error {
		value, err := tx.Get([]byte(formatBucket), []byte(formatKey))
		switch {
		case err == nil:
			if err := stored.UnmarshalBinary(value); err != nil {
				return fmt.Errorf("decode volume format: %w", err)
			}
			return nil
		case !errors.Is(err, ErrNotFound):
			return err
		}
		legacy := false
		if err := tx.ForEach([]byte(chunksBucket), nil, func(_, _ []byte) error {
			legacy = true
			return nil
		}); err != nil {
			return err
		}
		if legacy {
			return ErrLegacyVolume
		}
		encoded, err := expected.MarshalBinary()
		if err != nil {
			return err
		}
		if err := tx.Put([]byte(formatBucket), []byte(formatKey), encoded); err != nil {
			return err
		}
		stored = expected
		return nil
	}); err != nil {
		return fsformat.Volume{}, err
	}
	if !stored.Equal(expected) {
		return fsformat.Volume{}, fmt.Errorf("volume format differs: stored %s; requested %s", stored.String(), expected.String())
	}
	if syncer, ok := engine.(Syncer); ok {
		if err := syncer.Sync(ctx); err != nil {
			return fsformat.Volume{}, fmt.Errorf("persist volume format: %w", err)
		}
	}
	return stored, nil
}
