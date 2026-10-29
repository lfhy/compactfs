package chunk

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"time"

	"github.com/lfhy/gzipfs/backend"
	"github.com/lfhy/gzipfs/cache"
	"github.com/lfhy/gzipfs/codec"
)

// Store owns immutable compressed chunks and performs content-addressed
// deduplication. The hash is always over raw bytes, so codec changes do not
// silently alias incompatible data.
type Store struct {
	Backend  backend.Backend
	Codec    codec.Codec
	Fallback codec.Codec
	Cache    *cache.Cache
	// Hasher controls content addressing. A nil Hasher keeps the historical
	// SHA-256 behavior; FastHash is useful for high-throughput deployments.
	Hasher func([]byte) string
	// MaxAttempts is the total number of attempts for one immutable chunk. A
	// value below two disables retries. The filesystem config supplies a
	// bounded default for asynchronous write-back.
	MaxAttempts int
	// RetryBackoff is the delay before the second attempt. Each subsequent
	// delay doubles and is capped at one second.
	RetryBackoff time.Duration
}

func (s *Store) Put(ctx context.Context, raw []byte) (Ref, error) {
	if s == nil || s.Backend == nil || s.Codec == nil {
		return Ref{}, errors.New("chunk store backend and codec are required")
	}
	attempts := s.MaxAttempts
	if attempts <= 0 {
		attempts = 1
	}
	var lastErr error
	for attempt := 0; attempt < attempts; attempt++ {
		ref, err := s.putOnce(ctx, raw)
		if err == nil {
			return ref, nil
		}
		lastErr = err
		if attempt+1 >= attempts || !retryable(ctx, err) {
			break
		}
		if err := waitRetry(ctx, s.RetryBackoff, attempt); err != nil {
			return Ref{}, err
		}
	}
	return Ref{}, lastErr
}

func (s *Store) putOnce(ctx context.Context, raw []byte) (Ref, error) {
	hashFn := s.Hasher
	if hashFn == nil {
		hashFn = Hash
	}
	hash := hashFn(raw)
	key, err := Key(hash)
	if err != nil {
		return Ref{}, err
	}
	if object, err := s.Backend.Stat(ctx, key); err == nil {
		storedCodec := s.Codec.Name()
		// Store expanded/equal-size chunks as raw bytes. This also makes the
		// representation recoverable after a restart using only object size.
		if object.Size == int64(len(raw)) {
			storedCodec = "raw"
		}
		return Ref{Hash: hash, RawSize: int64(len(raw)), StoredSize: object.Size, Codec: storedCodec}, nil
	} else if !errors.Is(err, backend.ErrNotFound) {
		return Ref{}, err
	}
	var compressed bytes.Buffer
	stats, err := s.Codec.Encode(ctx, raw, &compressed)
	if err != nil && s.Fallback != nil && retryable(ctx, err) {
		compressed.Reset()
		stats, err = s.Fallback.Encode(ctx, raw, &compressed)
	}
	if err != nil {
		return Ref{}, fmt.Errorf("encode chunk %s: %w", hash, err)
	}
	data := compressed.Bytes()
	storedCodec := stats.Name
	if storedCodec == "" {
		storedCodec = s.Codec.Name()
	}
	if int64(len(data)) >= int64(len(raw)) {
		data = raw
		storedCodec = "raw"
	}
	if storedCodec != "raw" && stats.StoredSize != int64(len(data)) {
		return Ref{}, fmt.Errorf("codec size mismatch: stats=%d data=%d", stats.StoredSize, len(data))
	}
	if s.Cache != nil {
		// Cache is an independent persistent write-back/read path. Keep the
		// compressed object locally even when a backend attempt is transiently
		// unavailable; future reads can use the local copy without backend I/O.
		_ = s.Cache.Put(ctx, hash, data)
	}
	if err := s.Backend.Put(ctx, key, bytes.NewReader(data), int64(len(data))); err != nil {
		return Ref{}, fmt.Errorf("store chunk %s: %w", hash, err)
	}
	return Ref{Hash: hash, RawSize: int64(len(raw)), StoredSize: int64(len(data)), Codec: storedCodec}, nil
}

func retryable(ctx context.Context, err error) bool {
	if err == nil || ctx.Err() != nil {
		return false
	}
	return !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded)
}

func waitRetry(ctx context.Context, backoff time.Duration, attempt int) error {
	if backoff <= 0 {
		backoff = 50 * time.Millisecond
	}
	if attempt > 0 {
		for i := 0; i < attempt && backoff < time.Second; i++ {
			backoff *= 2
		}
	}
	if backoff > time.Second {
		backoff = time.Second
	}
	timer := time.NewTimer(backoff)
	defer timer.Stop()
	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (s *Store) Get(ctx context.Context, ref Ref, dst io.Writer) error {
	if s == nil || s.Backend == nil || s.Codec == nil {
		return errors.New("chunk store backend and codec are required")
	}
	key, err := Key(ref.Hash)
	if err != nil {
		return err
	}
	if s.Cache != nil {
		if data, hit, cacheErr := s.Cache.Get(ctx, ref.Hash); cacheErr == nil && hit {
			var decodeErr error
			if ref.Codec == "raw" {
				_, decodeErr = io.Copy(dst, bytes.NewReader(data))
			} else {
				decodeErr = s.decoder(ref.Codec).Decode(ctx, bytes.NewReader(data), dst)
			}
			if decodeErr == nil {
				return nil
			}
			// A stale or interrupted cache file should not hide a valid backend
			// object. Remove it and fall through to the durable copy.
			_ = s.Cache.Remove(ref.Hash)
		}
	}
	r, err := s.Backend.Get(ctx, key)
	if err != nil {
		return err
	}
	defer r.Close()
	if ref.Codec == "raw" {
		data, err := io.ReadAll(r)
		if err != nil {
			return err
		}
		if s.Cache != nil {
			_ = s.Cache.Put(ctx, ref.Hash, data)
		}
		_, err = io.Copy(dst, bytes.NewReader(data))
		return err
	}
	data, err := io.ReadAll(r)
	if err != nil {
		return err
	}
	if s.Cache != nil {
		_ = s.Cache.Put(ctx, ref.Hash, data)
	}
	return s.decoder(ref.Codec).Decode(ctx, bytes.NewReader(data), dst)
}

func (s *Store) decoder(name string) codec.Codec {
	if name != "" && s.Fallback != nil && s.Fallback.Name() == name && s.Codec.Name() != name {
		return s.Fallback
	}
	return s.Codec
}
