package chunk

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"

	"github.com/lfhy/gzipfs/backend"
	"github.com/lfhy/gzipfs/cache"
	"github.com/lfhy/gzipfs/codec"
)

// Store owns immutable compressed chunks and performs content-addressed
// deduplication. The hash is always over raw bytes, so codec changes do not
// silently alias incompatible data.
type Store struct {
	Backend backend.Backend
	Codec   codec.Codec
	Cache   *cache.Cache
	// Hasher controls content addressing. A nil Hasher keeps the historical
	// SHA-256 behavior; FastHash is useful for high-throughput deployments.
	Hasher func([]byte) string
}

func (s *Store) Put(ctx context.Context, raw []byte) (Ref, error) {
	if s == nil || s.Backend == nil || s.Codec == nil {
		return Ref{}, errors.New("chunk store backend and codec are required")
	}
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
		return Ref{Hash: hash, RawSize: int64(len(raw)), StoredSize: object.Size, Codec: s.Codec.Name()}, nil
	} else if !errors.Is(err, backend.ErrNotFound) {
		return Ref{}, err
	}
	var compressed bytes.Buffer
	stats, err := s.Codec.Encode(ctx, raw, &compressed)
	if err != nil {
		return Ref{}, fmt.Errorf("encode chunk %s: %w", hash, err)
	}
	data := compressed.Bytes()
	if err := s.Backend.Put(ctx, key, bytes.NewReader(data), int64(len(data))); err != nil {
		return Ref{}, fmt.Errorf("store chunk %s: %w", hash, err)
	}
	if s.Cache != nil {
		// Cache failures must not make the durable backend write fail. The cache
		// is an optimization and can be rebuilt from the immutable object.
		_ = s.Cache.Put(ctx, hash, data)
	}
	if stats.StoredSize != int64(len(data)) {
		return Ref{}, fmt.Errorf("codec size mismatch: stats=%d data=%d", stats.StoredSize, len(data))
	}
	return Ref{Hash: hash, RawSize: int64(len(raw)), StoredSize: int64(len(data)), Codec: stats.Name}, nil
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
			if err := s.Codec.Decode(ctx, bytes.NewReader(data), dst); err == nil {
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
	data, err := io.ReadAll(r)
	if err != nil {
		return err
	}
	if s.Cache != nil {
		_ = s.Cache.Put(ctx, ref.Hash, data)
	}
	return s.Codec.Decode(ctx, bytes.NewReader(data), dst)
}
