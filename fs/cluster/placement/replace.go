package placement

import (
	"bytes"
	"context"
	"errors"
	"io"

	"github.com/lfhy/compactfs/fs/chunk"
	clusterdata "github.com/lfhy/compactfs/fs/cluster/data"
)

// ReplaceRepresentation publishes a second immutable representation for one
// content hash and atomically changes the placement index from expected to the
// new representation. The old Data object is deliberately retained: namespace
// references which still carry its DataVolumeID remain readable until their
// own CAS replacement succeeds and normal GC proves that the old object is no
// longer rooted.
//
// The operation has the same RF3 receipt, Authority admission and native Sync
// boundary as Prepare/Publish. expected is a placement CAS, not a hint; a
// concurrent writer or another compactor returns ErrPlacementChanged without
// changing the index.
func (s *Store) ReplaceRepresentation(ctx context.Context, key string, expected Record, descriptor clusterdata.Descriptor, encoded io.Reader) (Record, error) {
	if err := s.beginOperation(ctx); err != nil {
		return Record{}, err
	}
	defer s.endOperation()
	key, err := cleanKey(key)
	if err != nil {
		return Record{}, err
	}
	if expected.Descriptor.NamespaceID != s.namespaceID || expected.Descriptor.RawHash == "" ||
		descriptor.NamespaceID != s.namespaceID || descriptor.RawHash != expected.Descriptor.RawHash ||
		descriptor.RawSize != expected.Descriptor.RawSize || descriptor.Codec == "" ||
		descriptor.Codec == chunk.CDCCodec || descriptor.Codec == chunk.StagedCodec {
		return Record{}, clusterdata.ErrIntegrity
	}
	if descriptor.Validate(s.cfg.MaxObjectBytes) != nil {
		return Record{}, clusterdata.ErrIntegrity
	}
	if descriptor.EncodedSize < 1 || descriptor.EncodedSize > s.cfg.MaxObjectBytes {
		return Record{}, clusterdata.ErrIntegrity
	}
	payload := make([]byte, int(descriptor.EncodedSize))
	if _, err := io.ReadFull(contextReader{ctx: ctx, r: encoded}, payload); err != nil {
		return Record{}, err
	}
	var extra [1]byte
	if n, readErr := io.ReadFull(contextReader{ctx: ctx, r: encoded}, extra[:]); n != 0 || !errors.Is(readErr, io.EOF) {
		return Record{}, errors.New("replacement representation size mismatch")
	}
	if chunk.Hash(payload) != descriptor.EncodedHash {
		return Record{}, clusterdata.ErrIntegrity
	}
	physical, err := s.scopedKey(key)
	if err != nil {
		return Record{}, err
	}
	unlock, err := s.keyLock(ctx, physical)
	if err != nil {
		return Record{}, err
	}
	defer unlock()
	current, err := s.record(ctx, key)
	if err != nil {
		return Record{}, err
	}
	if fingerprint(current) != fingerprint(expected) {
		return Record{}, ErrPlacementChanged
	}
	prepared, err := s.prepareObject(ctx, key, descriptor, true, false)
	if err != nil {
		return Record{}, err
	}
	if prepared.Existing {
		// An identical descriptor is already canonical. The expected check above
		// still proves that this is the representation the caller observed.
		return prepared.Record, nil
	}
	if err := s.uploadPrepared(ctx, prepared, payload); err != nil {
		return Record{}, err
	}
	result, err := s.record(ctx, key)
	if err != nil {
		return Record{}, err
	}
	if result.Descriptor != descriptor {
		return Record{}, errors.New("replacement publication returned an unexpected descriptor")
	}
	return result, nil
}

// ReplaceRawWithCodec is a small convenience for workers which already have
// the encoded bytes and only need to construct the authenticated descriptor.
// It intentionally does not encode or choose a codec; the caller owns that
// policy and must pass the exact bytes it intends to replicate.
func (s *Store) ReplaceRawWithCodec(ctx context.Context, key string, expected Record, codecName string, encoded []byte) (Record, error) {
	descriptor, err := clusterdata.NewScopedDescriptor(s.namespaceID, expected.Descriptor.RawHash, expected.Descriptor.RawSize, codecName, encoded)
	if err != nil {
		return Record{}, err
	}
	return s.ReplaceRepresentation(ctx, key, expected, descriptor, bytes.NewReader(encoded))
}
