package chunk

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"

	"github.com/lfhy/gzipfs/backend"
	"github.com/lfhy/gzipfs/codec"
)

// Store owns immutable compressed chunks and performs content-addressed
// deduplication. The hash is always over raw bytes, so codec changes do not
// silently alias incompatible data.
type Store struct {
	Backend backend.Backend
	Codec   codec.Codec
}

func (s *Store) Put(ctx context.Context, raw []byte) (Ref, error) {
	if s == nil || s.Backend == nil || s.Codec == nil {
		return Ref{}, errors.New("chunk store backend and codec are required")
	}
	hash := Hash(raw)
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
	r, err := s.Backend.Get(ctx, key)
	if err != nil {
		return err
	}
	defer r.Close()
	return s.Codec.Decode(ctx, r, dst)
}
