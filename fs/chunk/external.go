package chunk

import (
	"context"
	"errors"
	"io"
)

// ReferenceResolver optionally exposes the canonical immutable representation
// held by a backend's content directory. It avoids probing encoded payloads
// and carries stable distributed locators without coupling chunk to an RPC.
type ReferenceResolver interface {
	ResolveChunkReference(context.Context, string, int64) (Ref, error)
}

// RepresentationPutter optionally publishes encoded bytes with their original
// content identity. Backends with a content directory use this instead of
// guessing raw hash or codec from opaque Backend.Put bytes. The reader is
// borrowed, consumed before return and never closed. Publication is immutable;
// a concurrent winner may return backend.ErrExists and is then resolved through
// ReferenceResolver. An advertised implementation must not silently fall back
// to a metadata-free write.
type RepresentationPutter interface {
	PutChunk(context.Context, Ref, io.Reader) error
}

// ExistingReference preserves the codec of the already committed representation.
func (s *Store) ExistingReference(ctx context.Context, hash string, rawSize int64) (Ref, error) {
	key, err := Key(hash)
	if err != nil {
		return Ref{}, err
	}
	return s.existingReference(ctx, key, hash, rawSize)
}

func (s *Store) existingReference(ctx context.Context, key, hash string, rawSize int64) (Ref, error) {
	if resolver, ok := s.Backend.(ReferenceResolver); ok {
		ref, err := resolver.ResolveChunkReference(ctx, hash, rawSize)
		if err != nil {
			return Ref{}, err
		}
		if ref.Hash != hash || ref.RawSize != rawSize || ref.StoredSize < 0 || ref.Codec == CDCCodec || ref.Codec == StagedCodec || ref.Manifest != "" {
			return Ref{}, errors.New("backend returned invalid canonical chunk reference")
		}
		if _, ok := LookupCodec(ref.Codec); !ok {
			return Ref{}, ErrUnknownCodec
		}
		if err := ValidateLocation(ref); err != nil {
			return Ref{}, err
		}
		return ref, nil
	}
	obj, err := s.Backend.Stat(ctx, key)
	if err != nil {
		return Ref{}, err
	}
	c, err := s.existingCodec(ctx, key, obj.Size, rawSize)
	if err != nil {
		return Ref{}, err
	}
	return Ref{Hash: hash, RawSize: rawSize, StoredSize: obj.Size, Codec: c}, nil
}

// ManifestReference builds the existing versioned CDC representation; callers
// may replace child refs with canonical representations after global dedup.
func ManifestReference(hash string, rawSize int64, refs []Ref) (Ref, error) {
	if len(refs) == 1 {
		return refs[0], nil
	}
	manifest, err := makeManifest(refs)
	if err != nil {
		return Ref{}, err
	}
	var stored int64
	for _, r := range refs {
		stored += r.StoredSize
	}
	r := Ref{Hash: hash, RawSize: rawSize, StoredSize: stored, Codec: CDCCodec, Manifest: manifest}
	_, err = LeafRefs(r)
	return r, err
}
